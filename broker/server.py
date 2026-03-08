import datetime
import json
import socket
import sys
import threading
import time
import traceback
from collections import defaultdict

from db import SQLServer
from decoder import MQTTDecoder
from packet_creator import PacketCreator

# from gui import BrokerGUI
from PyQt5.QtWidgets import QApplication


class MQTTBroker:
    def __init__(self, host="0.0.0.0", port=1883, gui_queues=None):
        self.host = host
        self.port = port
        self.server_socket = None
        self.running = False

        self.clients = {}
        self.sessions = {}
        self.subscriptions = defaultdict(set)
        self.pending_qos1 = {}
        self.pending_qos2 = {}

        self.sql = SQLServer()
        self.retained = {}

        self.guiq = gui_queues

        self.accept_thread = None
        self.decoder = MQTTDecoder()
        self.packet_creator = PacketCreator()

    def start_server(self):
        if self.running:
            return
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(10)
        self.running = True
        print(f"Broker started on {self.host}:{self.port}")
        self._gui_put("log", f"Broker started on {self.host}:{self.port}")
        self.accept_thread = threading.Thread(target=self.accept_connections)
        self.accept_thread.start()
        self.keepalive_thread = threading.Thread(
            target=self.check_keepalive_loop, daemon=True
        )
        self.keepalive_thread.start()
        self.session_cleaner = threading.Thread(
            target=self._session_cleaner_loop, daemon=True
        )
        self.session_cleaner.start()
        self._load_retained_from_db()

    def stop_server(self):
        self.running = False
        try:
            self.server_socket.close()
        except:
            pass
        for s in list(self.clients.keys()):
            try:
                s.close()
            except:
                pass
        self.clients.clear()
        self._gui_put("log", "Broker stopped")

    def accept_connections(self):
        while self.running:
            try:
                assert self.server_socket is not None
                client_sock, addr = self.server_socket.accept()
                client_sock.settimeout(1.0)
                self.clients[client_sock] = {
                    "client_id": None,
                    "username": "None",
                    "last_seen": time.time(),
                    "keep_alive": 60,
                    "will": None,
                    "address": addr,
                    "socket": client_sock,
                }
                self._gui_put("log", f"Client connected from {addr}")
                t = threading.Thread(target=self.handle_client, args=(client_sock,))
                t.start()

            except Exception as e:
                if self.running:
                    print("Accept error:", e)
                    self._gui_put("log", f"Accept error: {e}")
                time.sleep(0.1)

    def _gui_put(self, key, item):
        if self.guiq and key in self.guiq:
            try:
                self.guiq[key].put(item)
            except:
                pass

    def process_disconnect(self, client_sock, graceful=True):
        if graceful:
            self._cleanup_client_socket(client_sock, abnormal=False)
            self._gui_put("log", "Client disconnect normal.")
        else:
            self._cleanup_client_socket(client_sock, abnormal=True)

    def handle_client(self, client_sock):
        addr = self.clients[client_sock]["address"]
        graceful_disconnect = False

        try:
            buffer = b""
            while self.running:
                try:
                    data = client_sock.recv(4096)
                except socket.timeout:
                    continue
                except Exception:
                    break
                if not data:
                    break
                buffer += data
                while True:
                    if len(buffer) < 2:
                        break
                    try:
                        rl, rc = self.__peek_remaining_length(buffer[1:])
                    except Exception:
                        break
                    total_len = 1 + rc + rl
                    if len(buffer) < total_len:
                        break
                    packet_bytes = buffer[:total_len]
                    buffer = buffer[total_len:]
                    ptype, packet = self.decoder.decode(packet_bytes)
                    if client_sock in self.clients:
                        self.clients[client_sock]["last_seen"] = time.time()
                    if ptype == "CONNECT":
                        self.procces_connect(packet, client_sock)
                    elif ptype == "PINGREQ":
                        self.procces_pingreq(client_sock)
                    elif ptype == "DISCONNECT":
                        expiry = packet.get("session_expiry")
                        if expiry is not None:
                            self.clients[client_sock]["session_expiry"] = expiry
                        graceful_disconnect = True
                        self.process_disconnect(client_sock, graceful=True)
                        return
                    elif ptype == "PUBLISH":
                        print("PUBLISH:", packet["topic"], packet["payload"])
                        self.process_publish(packet, client_sock)
                    elif ptype == "SUBSCRIBE":
                        self.process_subscribe(packet, client_sock)
                    elif ptype == "PUBACK":
                        self.process_puback(packet, client_sock)
                    elif ptype == "PUBREC":
                        self.process_pubrec(packet, client_sock)
                    elif ptype == "PUBREL":
                        self.process_pubrel(packet, client_sock)
                    elif ptype == "PUBCOMP":
                        self.process_pubcomp(packet, client_sock)
                    else:
                        self._gui_put("log", f"Pachet necunoscut de la {addr}:{ptype}")

        except Exception as e:
            print("handle_client error:", e)
            traceback.print_exc()
        finally:
            if not graceful_disconnect:
                self._cleanup_client_socket(client_sock, abnormal=True)

    def __peek_remaining_length(self, data):
        multiplier = 1
        value = 0
        bytes_consumed = 0
        for byte in data:
            bytes_consumed += 1
            value += (byte & 127) * multiplier
            if (byte & 128) == 0:
                break
            multiplier *= 128
        return value, bytes_consumed

    def procces_connect(self, packet, client_sock):
        addr = self.clients[client_sock]["address"]
        client_id = packet.get("client_id") or f"{addr}"
        username = packet.get("username")
        password = packet.get("password")
        keepalive = packet.get("keep_alive", 60)
        will = packet.get("will")
        clean_start = packet.get("clean_start", False)
        session_expiry = packet.get("session_expiry", 0)

        print(
            "DEBUG CONNECT:",
            "client_id=",
            client_id,
            "clean_start=",
            clean_start,
            "session_expiry=",
            session_expiry,
        )

        if packet.get("protocol_level") != 5:
            try:
                client_sock.send(self.packet_creator.build_connack(0, 0x01))
            except:
                pass
            self._cleanup_client_socket(client_sock, abnormal=False)
            return

        if username:
            if not self.sql.authenticate(username, password or ""):
                try:
                    client_sock.send(self.packet_creator.build_connack(0, 0x87))
                except:
                    pass
                self._cleanup_client_socket(client_sock)
                return

        info = self.clients.get(client_sock, {})
        info.update(
            {
                "client_id": client_id,
                "username": username,
                "keep_alive": keepalive,
                "last_seen": time.time(),
                "will": will,
                "address": addr,
                "session_expiry": session_expiry,
                "clean_start": clean_start,
            }
        )
        self.clients[client_sock] = info

        session_data = None
        session_present = 0
        if not clean_start:
            session_data = self.sql.load_session(client_id)
            if session_data:
                session_present = 1
                self.sessions[client_id] = session_data

        self._gui_put(
            "clients", ("add", client_id, f"{addr[0]}:{addr[1]}", time.time())
        )
        self._gui_put("log", f"Client {client_id} conectat de la {addr}")

        try:
            connack = self.packet_creator.build_connack(session_present, 0x00)
            client_sock.send(connack)
        except Exception as e:
            self._gui_put("log", f"Eroare trimitere connack: {e}")

        pend = self.sql.load_pending_for_client(client_id)
        if pend:
            for packet_id, topic, payload, qos, direction in pend:
                if direction == "out":
                    try:
                        self._send_publish_to_client_by_socket(
                            client_sock, topic, payload, qos, packet_id
                        )
                    except:
                        pass

    def procces_pingreq(self, client_sock):
        try:
            client_sock.send(self.packet_creator.build_pingresp())
            if client_sock in self.clients:
                self.clients[client_sock]["last_seen"] = time.time()
            self._gui_put("log", "PINGREQ primit - PINGRESP trimis.")
        except Exception as e:
            self._gui_put("log", f"Eroare PINGRESP: {e}")

    def process_subscribe(self, packet, client_sock):
        packet_id = packet.get("packet_id")
        topics = packet.get("topics", [])
        client_info = self.clients.get(client_sock, {})
        client_id = client_info.get("client_id")
        for topic, qos in topics:
            self.subscriptions[topic].add(client_id)
            if topic in self.retained:
                payload, rqos, ts = self.retained[topic]
                deliver_qos = min(rqos, qos)
                self._deliver_to_subscribers(topic, payload, deliver_qos)

            subs = sorted(list(self.subscriptions[topic]))
            self._gui_put("topics", ("update", topic, len(subs), subs))
            self._gui_put("log", f"{client_id} subscribed {topic} QoS{qos}")
        try:
            qos_levels = [q for (_, q) in topics]
            suback = self.packet_creator.build_suback(packet_id, qos_levels)
            client_sock.send(suback)
        except Exception as e:
            self._gui_put("log", f"Eroare SUBACK: {e}")

    def process_publish(self, packet, client_sock):
        topic = packet.get("topic")
        payload = packet.get("payload")
        qos = packet.get("qos", 0)
        packet_id = packet.get("packet_id")
        retain = packet.get("retain", False)
        client_info = self.clients.get(client_sock, {})
        publisher_id = client_info.get("client_id", "<unknown>")

        if isinstance(payload, (bytes, bytearray)):
            payload = payload.decode("utf-8", errors="replace")

        if retain:
            if payload == "" or payload is None:
                if topic in self.retained:
                    del self.retained[topic]
            else:
                self.retained[topic] = (payload, qos, time.time())
            self.sql.insert_message(topic, payload, qos, retain=1)
        if not retain:
            self.sql.insert_message(topic, payload, qos, retain=0)

        if qos == 0:
            self._deliver_to_subscribers(topic, payload, 0)
        elif qos == 1:
            if packet_id is not None:
                try:
                    client_sock.send(self.packet_creator.build_puback(packet_id))
                except:
                    pass
            self._deliver_to_subscribers(
                topic,
                payload,
                1,
                origin_packet_id=packet_id,
                origin_client_id=publisher_id,
            )
        elif qos == 2:
            if packet_id is None:
                return
            key = (publisher_id, packet_id)
            self.pending_qos2[key] = {
                "stage": "pubrec_sent",
                "topic": topic,
                "payload": payload,
            }
            self.sql.add_pending(
                publisher_id, packet_id, topic, payload, qos, direction="in"
            )
            self._gui_put("pending_refresh", True)
            try:
                client_sock.send(self.packet_creator.build_pubrec(packet_id))
            except:
                pass

        self._gui_put("messages", (topic, payload, qos, time.time(), retain))
        self._gui_put("log", f"PUBLISH {topic} QoS{qos} de la {publisher_id}")

    def process_puback(self, packet, client_sock):
        pid = packet.get("packet_id")
        client_id = self.clients.get(client_sock, {}).get("client_id")
        if not client_id:
            return
        key = (client_id, pid)
        if key in self.pending_qos1:
            del self.pending_qos1[key]
        self.sql.remove_pending(client_id, pid, direction="out")
        self._gui_put("pending_refresh", True)
        self._gui_put("log", f"PUBACK primit de la {client_id} pentru pid {pid}")

    def process_pubrec(self, packet, client_sock):
        pid = packet.get("packet_id")
        client_id = self.clients.get(client_sock, {}).get("client_id")
        key = (client_id, pid)
        if key in self.pending_qos2:
            self.pending_qos2[key]["stage"] = "pubrec_received"
            try:
                client_sock.send(self.packet_creator.build_pubrel(pid))
            except:
                pass
            self._gui_put("log", f"PUBREC primit de la {client_id} pid {pid}")

    def process_pubrel(self, packet, client_sock):
        pid = packet.get("packet_id")
        client_id = self.clients.get(client_sock, {}).get("client_id")
        key = (client_id, pid)
        entry = self.pending_qos2.get(key)
        if entry:
            topic = entry.get("topic")
            payload = entry.get("payload")
            self._deliver_to_subscribers(
                topic, payload, 2, origin_packet_id=pid, origin_client_id=client_id
            )
            self.sql.remove_pending(client_id, pid, direction="in")
            self._gui_put("pending_refresh", True)
            try:
                client_sock.send(self.packet_creator.build_pubcomp(pid))
            except:
                pass
            del self.pending_qos2[key]
            self._gui_put(
                "log", f"PUBREL primit si procesat de la {client_id} pid {pid}"
            )
        else:
            try:
                client_sock.send(self.packet_creator.build_pubcomp(pid))
            except:
                pass

    def process_pubcomp(self, packet, client_sock):
        pid = packet.get("packet_id")
        client_id = self.clients.get(client_sock, {}).get("client_id")
        key = (client_id, pid)
        if key in self.pending_qos2:
            del self.pending_qos2[key]
            self.sql.remove_pending(client_id, pid, direction="out")
            self._gui_put("pending_refresh", True)
            self._gui_put("log", f"PUBCOMP primit de la {client_id} pid {pid}")

    def _cleanup_client_socket(self, client_sock, abnormal=True):
        info = self.clients.pop(client_sock, None)
        if not info:
            return
        client_id = info.get("client_id") or str(info.get("address"))
        expiry = info.get("session_expiry", 0)
        client_subs = [
            topic
            for topic, clients in self.subscriptions.items()
            if client_id in clients
        ]

        if abnormal and info.get("will"):
            self._publish_will(info.get("will"))

        for topic in list(self.subscriptions.keys()):
            if client_id in self.subscriptions[topic]:
                self.subscriptions[topic].discard(client_id)
                subs = sorted(list(self.subscriptions[topic]))
                self._gui_put("topics", ("update", topic, len(subs), subs))

        self._gui_put("clients", ("remove", client_id, "", time.time()))
        self._gui_put(
            "log",
            f"Client {client_id} deconectat ({'abnormal' if abnormal else 'graceful'})",
        )

        try:
            client_sock.close()
        except:
            pass

        if info.get("client_id"):
            if expiry > 0:
                print(
                    f"DEBUG CLEANUP: client={client_id} "
                    f"clean_start={info.get('clean_start')} "
                    f"expiry={expiry}"
                )

                self.sql.save_session(
                    client_id,
                    {"subscriptions": client_subs},
                    expiry_seconds=expiry,
                )
            else:
                self.sql.delete_session(client_id)

    def check_keepalive_loop(self):
        while self.running:
            now = time.time()
            for sock, info in list(self.clients.items()):
                last = info.get("last_seen", now)
                keep = info.get("keep_alive", 60)
                if keep == 0:
                    continue
                timeout = last + 1.5 * keep
                if now > timeout:
                    client_id = info.get("client_id") or str(info.get("address"))
                    self._gui_put("log", f"KeepAlive timeout pentru {client_id}")

                    self._cleanup_client_socket(sock, abnormal=True)
            time.sleep(1)

    def _publish_will(self, will):
        topic = will.get("topic")
        payload = will.get("payload")
        qos = will.get("qos", 0)
        retain = will.get("retain", False)
        if retain:
            self.retained[topic] = (payload, qos, time.time())
            self.sql.insert_message(topic, payload, qos, retain=1)
        else:
            self.sql.insert_message(topic, payload, qos, retain=0)
        self._deliver_to_subscribers(topic, payload, qos)

        self._gui_put("messages", (topic, payload, qos, time.time(), retain))
        self._gui_put(
            "log", f"LAST WILL -> {topic} QoS{qos} retain={int(bool(retain))}"
        )

    def _deliver_to_subscribers(
        self, topic, payload, pub_qos, origin_packet_id=None, origin_client_id=None
    ):
        for sock, info in list(self.clients.items()):
            client_id = info.get("client_id")
            if not client_id:
                continue

            if client_id not in self.subscriptions.get(topic, set()):
                continue

            try:
                if pub_qos == 0:
                    self._send_publish_to_client_by_socket(
                        sock, topic, payload, 0
                    )

                elif pub_qos == 1:
                    packet_id = int(time.time() * 1000) & 0xFFFF

                    self.pending_qos1[(client_id, packet_id)] = (topic, payload)
                    self.sql.add_pending(
                        client_id, packet_id, topic, payload, 1, "out"
                    )
                    self._gui_put("pending_refresh", True)

                    self._send_publish_to_client_by_socket(
                        sock, topic, payload, 1, packet_id
                    )

                elif pub_qos == 2:
                    packet_id = int(time.time() * 1000) & 0xFFFF

                    self.pending_qos2[(client_id, packet_id)] = {
                        "stage": "publish_sent",
                        "topic": topic,
                        "payload": payload,
                    }
                    self.sql.add_pending(
                        client_id, packet_id, topic, payload, 2, "out"
                    )
                    self._gui_put("pending_refresh", True)

                    self._send_publish_to_client_by_socket(
                        sock, topic, payload, 2, packet_id
                    )

            except Exception:
                pass

        if pub_qos == 0:
            return

        try:
            cursor = self.sql.conn.cursor()
            cursor.execute("SELECT client_id, session_data FROM sessions")
            rows = cursor.fetchall()
        except Exception:
            return

        for client_id, session_json in rows:
            try:
                session = json.loads(session_json)
            except Exception:
                continue

            if topic not in session.get("subscriptions", []):
                continue

            if self._socket_for_client_id(client_id):
                continue

            packet_id = int(time.time() * 1000) & 0xFFFF

            self.sql.add_pending(
                client_id,
                packet_id,
                topic,
                payload,
                pub_qos,
                direction="out",
            )
            self._gui_put("pending_refresh", True)

    def _socket_for_client_id(self, client_id):
        for sock, info in self.clients.items():
            if info.get("client_id") == client_id:
                return sock
        return None

    def _send_publish_to_client_by_socket(
        self, sock, topic, payload, qos, packet_id=None
    ):
        try:
            topic_b = topic.encode()
            var = len(topic_b).to_bytes(2, "big") + topic_b
            payload_b = payload.encode() if isinstance(payload, str) else payload
            variable = var
            if qos > 0:
                if packet_id is None:
                    packet_id = int(time.time() * 1000) & 0xFFFF
                variable += packet_id.to_bytes(2, "big")
            variable += b"\x00"
            remaining = len(variable) + len(payload_b)
            rem = bytes()
            x = remaining
            while True:
                byte = x % 128
                x //= 128
                if x > 0:
                    byte |= 0x80
                rem += bytes([byte])
                if x == 0:
                    break
            fixed = 0x30 | (qos << 1)
            pkt = bytes([fixed]) + rem + variable + payload_b
            sock.send(pkt)
        except Exception:
            pass

    def _session_cleaner_loop(self):
        while self.running:
            try:
                self.sql.delete_expired_sessions()
            except:
                pass
            time.sleep(60)

    def _load_retained_from_db(self):
        try:
            curr = self.sql.conn.cursor()
            curr.execute(
                "SELECT topic, payload, qos, MAX(timestamp) FROM messages WHERE retain=1 GROUP BY topic"
            )
            for topic, payload, qos, timestamp in curr.fetchall():
                self.retained[topic] = (payload, qos, timestamp)
        except Exception as e:
            print("Error loading retained messages:", e)


# if __name__ == "__main__":
#    app = QApplication(sys.argv)
#    gui = BrokerGUI()
#    gui.show()
#    broker = MQTTBroker(gui=gui)
#    broker.start_server()
#    sys.exit(app.exec_())
