"""[tip_mesaj] [lungime] [conținut]"""
import struct
class PacketCreator:
    def __init__(self):
        pass

    def _encode_remaining_length(self, length) -> bytes:
        encoded = []
        while True:
            byte = length % 128
            length //= 128
            if length > 0:
                byte |= 0x80
            encoded.append(byte)
            if length == 0:
                break

        if len(encoded) > 4:
            raise ValueError("length too large")

        return bytes(encoded)


    def enc_utf8(self, s: str) -> bytes:
        b = s.encode("utf-8")
        return struct.pack("!H", len(b)) + b

    def enc_bin(self, b: bytes) -> bytes:
        return struct.pack("!H", len(b)) + b

    def enc_props(self, props_raw= None) -> bytes:
        if not props_raw:
            return b"\x00"
        return self._encode_remaining_length(len(props_raw)) + props_raw


    def build_publish(self, topic, payload, qos=0, packet_id=None, dup=False, retain=False, props_raw=None):
        """
        PUBLISH:
        VH: Topic Name, (Packet ID if QoS>0), Properties
        Payload: bytes
        DUP|QOS|QOS|RETAIN
        """
        flags = 0
        if dup:
            flags |= 0x08
        flags |= (qos << 1)
        if retain:
            flags |= 0x01

        fixed = bytes([(3 << 4) | flags])

        vh = self.enc_utf8(topic)

        if qos > 0:
            if packet_id is None:
                raise ValueError("required QoS > 0")
            vh += struct.pack("!H", packet_id)

        vh += self.enc_props(props_raw)

        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        elif not isinstance(payload, (bytes, bytearray)):
            payload = str(payload).encode("utf-8")

        body = vh + bytes(payload)
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body

    def build_subscribe(self, packet_id, topics, props_raw=None):
        """
        SUBSCRIBE:
        Fixed: 0x82
        VH: Packet ID + Properties
        Payload: [Topic Filter][Options]
          Options byte: bits 0-1 = QoS
        topics: list of (topic, qos) sau (topic, options_byte)
        """
        fixed = bytes([0x82])

        vh = struct.pack("!H", packet_id) + self.enc_props(props_raw)

        payload = b""
        for item in topics:
            if len(item) != 2:
                raise ValueError("topics items must be (topic, qos) or (topic, options)")

            t, v = item
            payload += self.enc_utf8(t)

            if v in (0, 1, 2):
                options = v & 0x03
            else:
                options = v & 0xFF

            payload += bytes([options])

        body = vh + payload
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body

    def build_unsubscribe(self, packet_id, topics, props_raw=None):
        """
        UNSUBSCRIBE:
        Fixed: 0xA2
        VH: Packet ID + Properties
        Payload: [Topic Filter]...
        """
        fixed = bytes([0xA2])

        vh = struct.pack("!H", packet_id) + self.enc_props(props_raw)

        payload = b""
        for topic in topics:
            payload += self.enc_utf8(topic)

        body = vh + payload
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body

    def build_connack(self, session_present, return_code, props_raw=None):
        """
        CONNACK:
        Fixed: 0x20
        VH: ack_flags(1) + reason_code(1) + properties
        """
        fixed = bytes([0x20])
        vh = bytes([session_present & 0x01, return_code & 0xFF]) + self.enc_props(props_raw)
        rl = self._encode_remaining_length(len(vh))
        return fixed + rl + vh

    def build_suback(self, packet_id, qos_levels, props_raw=None):
        """
        SUBACK:
        Fixed: 0x90
        VH: Packet ID + Properties
        Payload: Reason Codes (de obicei 0/1/2 = success QoS 0/1/2)
        """
        fixed = bytes([0x90])
        body = struct.pack("!H", packet_id) + self.enc_props(props_raw) + bytes(qos_levels)
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body

    def build_unsuback(self, packet_id, reason_codes=None, props_raw=None):
        """
        UNSUBACK:
        Fixed: 0xB0
        VH: Packet ID + Properties
        Payload: Reason Codes (1 byte per topic)
        """
        fixed = bytes([0xB0])
        if reason_codes is None:
            reason_codes = []
        body = struct.pack("!H", packet_id) + self.enc_props(props_raw) + bytes(reason_codes)
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body

    def build_puback(self, packet_id, reason_code=0x00, props_raw=None):
        """
        PUBACK:
        Packet ID + Reason Code + Properties
        """
        fixed = bytes([0x40])
        body = struct.pack("!H", packet_id) + bytes([reason_code & 0xFF]) + self.enc_props(props_raw)
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body

    def build_pubrec(self, packet_id, reason_code=0x00, props_raw=None):
        fixed = bytes([0x50])
        body = struct.pack("!H", packet_id) + bytes([reason_code & 0xFF]) + self.enc_props(props_raw)
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body

    def build_pubrel(self, packet_id, reason_code=0x00, props_raw=None):
        """
        PUBREL:
        Fixed header MUST be 0x62 (flags=0x2)
        """
        fixed = bytes([0x62])
        body = struct.pack("!H", packet_id) + bytes([reason_code & 0xFF]) + self.enc_props(props_raw)
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body

    def build_pubcomp(self, packet_id, reason_code=0x00, props_raw=None):
        fixed = bytes([0x70])
        body = struct.pack("!H", packet_id) + bytes([reason_code & 0xFF]) + self.enc_props(props_raw)
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body

    def build_pingresp(self):
        return bytes([0xD0, 0x00])

    def build_disconnect(self, reason_code=0x00, props_raw=None):
        """
        ISCONNECT:
        Reason Code + Properties
        (Teoretic RL poate fi 0, dar aici trimitem minim MQTT5 complet.)
        """
        fixed = bytes([0xE0])
        body = bytes([reason_code & 0xFF]) + self.enc_props(props_raw)
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body

    def build_auth(self, reason_code=0x00, props_raw=None):
        """
        AUTH:
        Reason Code + Properties
        """
        fixed = bytes([0xF0])
        body = bytes([reason_code & 0xFF]) + self.enc_props(props_raw)
        rl = self._encode_remaining_length(len(body))
        return fixed + rl + body