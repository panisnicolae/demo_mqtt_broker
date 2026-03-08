import struct


class MQTTDecoder:
    def __init__(self):
        pass

    def read_utf8(self, data: bytes, pos: int):
        if pos + 2 > len(data):
            raise ValueError("Error UTF-8")
        ln = struct.unpack_from("!H", data, pos)[0]
        pos += 2
        if pos + ln > len(data):
            raise ValueError("Error UTF-8")
        s = data[pos : pos + ln].decode()
        pos += ln
        return s, pos

    def read_bin(self, data: bytes, pos: int):
        if pos + 2 > len(data):
            raise ValueError("Error binary length")
        ln = struct.unpack_from("!H", data, pos)[0]
        pos += 2
        if pos + ln > len(data):
            raise ValueError("Error binary length")
        b = data[pos : pos + ln]
        pos += ln
        return b, pos

    def read_properties(self, data: bytes, pos: int):
        prop_len, used = self.length_decoder(data[pos:])
        pos += used
        end = pos + prop_len
        if end > len(data):
            raise ValueError("Error properties length")
        props_raw = data[pos:end]
        pos = end
        return props_raw, pos

    def _validate_fixed_flags(self, packet_type: int, flags: int):
        if packet_type == 8 and flags != 0x2:
            raise ValueError("Invalid flags for SUBSCRIBE")
        if packet_type == 10 and flags != 0x2:
            raise ValueError("Invalid flags for UNSUBSCRIBE")
        if packet_type == 6 and flags != 0x2:
            raise ValueError("Invalid flags for PUBREL")

    def decode(self, data: bytes):
        if len(data) < 2:
            return ("UNKNOWN", {})

        packet_type = data[0] >> 4
        flags = data[0] & 0x0F  # DUP, QoS, RETAIN pentru PUBLISH

        # Remaining Length
        length_mesaj, consumat = self.length_decoder(data[1:])
        payload = data[1 + consumat : 1 + consumat + length_mesaj]

        if packet_type == 1:
            return ("CONNECT", self.decode_connect(payload))
        elif packet_type == 2:
            return ("CONNACK", self.decode_connack(payload))
        elif packet_type == 3:
            return ("PUBLISH", self.decode_publish(flags, payload))
        elif packet_type == 4:
            return ("PUBACK", self.decode_puback(payload))
        elif packet_type == 5:
            return ("PUBREC", self.decode_puback(payload))
        elif packet_type == 6:
            return ("PUBREL", self.decode_puback(payload))
        elif packet_type == 7:
            return ("PUBCOMP", self.decode_puback(payload))
        elif packet_type == 8:
            return ("SUBSCRIBE", self.decode_subscribe(payload))
        elif packet_type == 9:
            return ("SUBACK", self.decode_suback(payload))
        elif packet_type == 10:
            return ("UNSUBSCRIBE", self.decode_unsubscribe(payload))
        elif packet_type == 11:
            return ("UNSUBACK", self.decode_unsuback(payload))
        elif packet_type == 12:
            return ("PINGREQ", {})
        elif packet_type == 13:
            return ("PINGRESP", {})
        elif packet_type == 14:
            return ("DISCONNECT", self.decode_disconnect(payload))
        elif packet_type == 15:
            return ("AUTH", self.decode_auth(payload))
        else:
            return ("UNKNOWN", {})

    def length_decoder(self, data):
        consumat = 0
        value = 0
        multip = 1
        for byte in data:
            consumat += 1
            value += (byte & 127) * multip

            if (byte & 128) == 0:
                break

            multip *= 128

        return value, consumat

    """ !H -> unsigned short (2 bytes)
    [Protocol Name Length] 2 bytes
    [Protocol Name]        N bytes
    [Protocol Level]       1 byte
    [Connect Flags]        1 byte
    [Keep Alive]           2 bytes
    [ClientID Length]      2 bytes
    [ClientID]             N bytes
    [Username Length]      2 bytes
    [Username]             N bytes
    [Password Length]      2 bytes
    [Password]             N bytes"""

    def decode_connect(self, data):
        pos = 0

        proto_name, pos = self.read_utf8(data, pos)

        if pos >= len(data):
            raise ValueError("CONNECT   no protocol level")
        proto_level = data[pos]
        pos += 1
        print(proto_name, proto_level)

        if pos >= len(data):
            raise ValueError("CONNECT   no connect flags")
        connect_flags = data[pos]
        if connect_flags & 0x01:
            raise ValueError("Invalid CONNECT flags")

        if (connect_flags & 0x40) and not (connect_flags & 0x80):
            raise ValueError("Password without username")

        if proto_name != "MQTT" or proto_level != 5:
            raise ValueError("Unsupported protocol")

        pos += 1

        if pos + 2 > len(data):
            raise ValueError("CONNECT  no keep alive")
        keep_alive = struct.unpack_from("!H", data, pos)[0]
        pos += 2

        connect_properties_raw, pos = self.read_properties(data, pos)
        session_expiry = self.parse_connect_properties(connect_properties_raw)

        # Client ID
        client_id, pos = self.read_utf8(data, pos)
        if client_id == "":
            client_id = None

        username = None
        password = None
        will = None

        if connect_flags & 0x04:
            will_properties_raw, pos = self.read_properties(data, pos)

            will_topic, pos = self.read_utf8(data, pos)

            will_payload, pos = self.read_bin(data, pos)

            will = {
                "topic": will_topic,
                "payload": will_payload,
                "qos": (connect_flags >> 3) & 0x03,
                "retain": bool(connect_flags & 0x20),
                "properties_raw": will_properties_raw,
            }

        if connect_flags & 0x80:
            username, pos = self.read_utf8(data, pos)

        if connect_flags & 0x40:
            password, pos = self.read_utf8(data, pos)
            # try:
            # password = pass_bin.decode()
            # except Exception:
            # password = pass_bin

        clean_start = bool(connect_flags & 0x02)

        return {
            "client_id": client_id,
            "protocol_name": proto_name,
            "protocol_level": proto_level,
            "keep_alive": keep_alive,
            "username": username,
            "password": password,
            "will": will,
            "clean_start": clean_start,
            "session_expiry": session_expiry,
            "properties_raw": connect_properties_raw,
        }

    def parse_connect_properties(self, props: bytes):
        pos = 0
        expiry = 0

        while pos < len(props):
            prop_id = props[pos]
            pos += 1

            if prop_id == 0x11:
                expiry = int.from_bytes(props[pos : pos + 4], "big")
                pos += 4

            elif prop_id == 0x21:
                pos += 2

            elif prop_id == 0x27:
                pos += 4

            elif prop_id == 0x22:
                pos += 2

            elif prop_id == 0x19:
                pos += 1

            elif prop_id == 0x17:
                pos += 1

            else:
                break

        return expiry

    def decode_publish(self, flags, data):
        pos = 0

        topic, pos = self.read_utf8(data, pos)

        qos = (flags >> 1) & 0x03
        dup = bool((flags >> 3) & 0x01)
        retain = bool(flags & 0x01)

        packet_id = None

        if qos > 0:
            if pos + 2 > len(data):
                raise ValueError("PUBLISH   missing packet_id")
            packet_id = struct.unpack_from("!H", data, pos)[0]
            pos += 2

        properties_raw, pos = self.read_properties(data, pos)

        payload = data[pos:]

        return {
            "topic": topic,
            "qos": qos,
            "dup": dup,
            "retain": retain,
            "packet_id": packet_id,
            "properties_raw": properties_raw,
            "payload": payload,
        }

    """CLIENTUL SE ABONEAZA LA ANUMITE TOPICURI
        STRUCTURA:
             [packet id]
            [topic 1] [QoS 1]
            [topic 2] [QoS 2]
    """

    def decode_subscribe(self, data):
        pos = 0
        if len(data) < 2:
            raise ValueError("SUBSCRIBE     missing packet_id")
        packet_id = struct.unpack_from("!H", data, pos)[0]
        pos += 2

        properties_raw, pos = self.read_properties(data, pos)

        topics = []
        while pos < len(data):
            topic, pos = self.read_utf8(data, pos)
            if pos >= len(data):
                raise ValueError("SUBSCRIBE   missing options")
            options = data[pos]
            pos += 1

            qos = options & 0x03  # MQTT5: qos în bits 0-1
            topics.append((topic, qos))

        return {
            "packet_id": packet_id,
            "properties_raw": properties_raw,
            "topics": topics,
        }

    def decode_puback(self, data):
        if len(data) < 2:
            raise ValueError("PUB   missing packet_id")

        pos = 0
        pid = struct.unpack_from("!H", data, pos)[0]
        pos += 2

        reason_code = None
        properties_raw = b""

        if pos < len(data):
            reason_code = data[pos]
            pos += 1

        if pos < len(data):
            properties_raw, pos = self.read_properties(data, pos)

        return {
            "packet_id": pid,
            "reason_code": reason_code,
            "properties_raw": properties_raw,
        }

    def decode_connack(self, data):
        pos = 0
        if len(data) < 2:
            raise ValueError("CONNACK   missing fields")
        ack_flags = data[pos]
        pos += 1
        reason_code = data[pos]
        pos += 1
        properties_raw, pos = self.read_properties(data, pos)
        return {
            "session_present": bool(ack_flags & 0x01),
            "reason_code": reason_code,
            "properties_raw": properties_raw,
        }

    def decode_suback(self, data):
        pos = 0
        if len(data) < 2:
            raise ValueError("SUBACK    missing packet_id")
        packet_id = struct.unpack_from("!H", data, pos)[0]
        pos += 2

        properties_raw, pos = self.read_properties(data, pos)

        reason_codes = list(data[pos:])
        return {
            "packet_id": packet_id,
            "properties_raw": properties_raw,
            "reason_codes": reason_codes,
        }

    def decode_unsubscribe(self, data):
        pos = 0
        if len(data) < 2:
            raise ValueError("UNSUBSCRIBE    missing packet_id")
        packet_id = struct.unpack_from("!H", data, pos)[0]
        pos += 2

        properties_raw, pos = self.read_properties(data, pos)

        topics = []
        while pos < len(data):
            topic, pos = self.read_utf8(data, pos)
            topics.append(topic)

        return {
            "packet_id": packet_id,
            "properties_raw": properties_raw,
            "topics": topics,
        }

    # 🔁 CHANGED: decode_unsuback() — MQTT5: PacketID + Properties + Reason Codes

    def decode_unsuback(self, data):
        pos = 0
        if len(data) < 2:
            raise ValueError("UNSUBACK      missing packet_id")
        packet_id = struct.unpack_from("!H", data, pos)[0]
        pos += 2

        properties_raw, pos = self.read_properties(data, pos)
        reason_codes = list(data[pos:])

        return {
            "packet_id": packet_id,
            "properties_raw": properties_raw,
            "reason_codes": reason_codes,
        }

    def build_pingresp(self):
        return bytes([0xD0, 0x00])

    def decode_disconnect(self, data):
        pos = 0
        reason_code = 0x00
        properties_raw = b""

        if len(data) == 0:
            return {"reason_code": reason_code, "properties_raw": properties_raw}

        reason_code = data[0]
        pos = 1

        if pos < len(data):
            properties_raw, pos = self.read_properties(data, pos)

        return {"reason_code": reason_code, "properties_raw": properties_raw}

    def decode_auth(self, data):
        if len(data) == 0:
            raise ValueError("AUTH  missing reason_code ")
        pos = 0
        reason_code = data[pos]
        pos += 1
        properties_raw, pos = self.read_properties(data, pos)
        return {"reason_code": reason_code, "properties_raw": properties_raw}
