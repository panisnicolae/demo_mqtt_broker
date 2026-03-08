# gui.py
import datetime
import sys
import time
from queue import Empty, Queue

from PyQt5.QtCore import QTimer
from PyQt5.QtWidgets import (
    QApplication,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QPushButton,
    QTabWidget,
    QTextEdit,
    QVBoxLayout,
    QWidget,
)
from server import MQTTBroker


def ts_str(unix_ts) -> str:
    try:
        return datetime.datetime.fromtimestamp(int(unix_ts)).isoformat(
            sep=" ", timespec="seconds"
        )
    except:
        return str(unix_ts)


class BrokerGUI(QWidget):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("=Broker Admin")
        self.resize(1100, 700)

        self.guiq = {
            "log": Queue(),
            "clients": Queue(),  # ("add/remove", client_id, addr, ts)
            "topics": Queue(),  # ("update", topic, count, [client_ids])
            "messages": Queue(),  # (topic, payload, qos, ts, retain)
            "pending_refresh": Queue(),  # True
        }

        self.broker = MQTTBroker(gui_queues=self.guiq)

        root = QVBoxLayout(self)

        # Top controls
        controls = QHBoxLayout()
        self.start_btn = QPushButton("Start Broker")
        self.stop_btn = QPushButton("Stop Broker")
        self.refresh_btn = QPushButton("Refresh DB Views")
        self.clear_log_btn = QPushButton("Clear Log")
        controls.addWidget(self.start_btn)
        controls.addWidget(self.stop_btn)
        controls.addWidget(self.refresh_btn)
        controls.addWidget(self.clear_log_btn)
        root.addLayout(controls)

        self.tabs = QTabWidget()
        root.addWidget(self.tabs)

        # TAB 1: Live monitor (clients/topics/log)
        tab_live = QWidget()
        live_layout = QHBoxLayout(tab_live)

        left = QVBoxLayout()
        left.addWidget(QLabel("Clienți conectați (live):"))
        self.clients_list = QListWidget()
        left.addWidget(self.clients_list)

        left.addWidget(QLabel("Topicuri active + abonați (live):"))
        self.topics_live_list = QListWidget()
        left.addWidget(self.topics_live_list)

        live_layout.addLayout(left, 1)

        right = QVBoxLayout()
        right.addWidget(QLabel("Log broker (live):"))
        self.log_text = QTextEdit()
        self.log_text.setReadOnly(True)
        right.addWidget(self.log_text, 2)

        right.addWidget(QLabel("Ultimul mesaj (live) pentru topic selectat:"))
        self.live_topic_filter = QLineEdit()
        self.live_topic_filter.setPlaceholderText(
            "Selectează topic din listă sau scrie aici"
        )
        right.addWidget(self.live_topic_filter)
        self.live_messages_list = QListWidget()
        right.addWidget(self.live_messages_list, 2)

        live_layout.addLayout(right, 2)
        self.tabs.addTab(tab_live, "Live Monitor")

        # TAB 2: DB Topic History + last 10 messages
        tab_db = QWidget()
        db_layout = QHBoxLayout(tab_db)

        db_left = QVBoxLayout()
        db_left.addWidget(QLabel("Istoric topic-uri (din DB):"))
        self.db_topics_list = QListWidget()
        db_left.addWidget(self.db_topics_list)

        db_layout.addLayout(db_left, 1)

        db_right = QVBoxLayout()
        db_right.addWidget(QLabel("Ultimele 10 mesaje pentru topic (din DB):"))
        self.db_last10_list = QListWidget()
        db_right.addWidget(self.db_last10_list)

        db_layout.addLayout(db_right, 2)
        self.tabs.addTab(tab_db, "DB History")

        # TAB 3: Pending QoS1/QoS2 (stored)
        tab_pending = QWidget()
        pend_layout = QVBoxLayout(tab_pending)

        pend_layout.addWidget(QLabel("Mesaje pending (QoS1/QoS2) stocate în DB:"))
        self.pending_list = QListWidget()
        pend_layout.addWidget(self.pending_list)

        self.tabs.addTab(tab_pending, "Pending QoS")

        self.start_btn.clicked.connect(self.start_broker)
        self.stop_btn.clicked.connect(self.stop_broker)
        self.refresh_btn.clicked.connect(self.refresh_db_views)
        self.clear_log_btn.clicked.connect(self.log_text.clear)

        self.db_topics_list.itemSelectionChanged.connect(self._db_topic_selected)
        self.topics_live_list.itemSelectionChanged.connect(self._live_topic_selected)

        # periodic poll
        self.timer = QTimer()
        self.timer.setInterval(150)
        self.timer.timeout.connect(self.poll_queues)
        self.timer.start()

        # init DB views
        self.refresh_db_views()

    def start_broker(self):
        self._append_log("Starting broker...")
        self.broker.start_server()
        self.refresh_db_views()

    def stop_broker(self):
        self._append_log("Stopping broker...")
        self.broker.stop_server()

    def poll_queues(self):
        self._drain_log()
        self._drain_clients()
        self._drain_topics()
        self._drain_messages()
        self._drain_pending_refresh()

    def _drain_log(self):
        while True:
            try:
                msg = self.guiq["log"].get_nowait()
            except Empty:
                break
            self._append_log(msg)

    def _drain_clients(self):
        while True:
            try:
                ev = self.guiq["clients"].get_nowait()
            except Empty:
                break
            action, client_id, addr, ts = ev
            if action == "add":
                self.clients_list.addItem(f"{client_id} @ {addr} | {ts_str(ts)}")
            elif action == "remove":
                # remove first matching
                for i in range(self.clients_list.count()):
                    if self.clients_list.item(i).text().startswith(client_id + " "):
                        self.clients_list.takeItem(i)
                        break

    def _drain_topics(self):
        while True:
            try:
                ev = self.guiq["topics"].get_nowait()
            except Empty:
                break
            action, topic, count, subs = ev
            if action != "update":
                continue

            # update list item text
            line = f"{topic} ({count}) -> {', '.join(subs) if subs else '-'}"
            found = False
            for i in range(self.topics_live_list.count()):
                txt = self.topics_live_list.item(i).text()
                if txt.startswith(topic + " "):
                    self.topics_live_list.item(i).setText(line)
                    found = True
                    break
            if not found:
                self.topics_live_list.addItem(line)

    def _drain_messages(self):
        # show last messages only for selected topic (live)
        selected = self._selected_live_topic() or self.live_topic_filter.text().strip()

        while True:
            try:
                topic, payload, qos, ts, retain = self.guiq["messages"].get_nowait()
            except Empty:
                break

            if not selected:
                continue
            if topic != selected:
                continue

            self.live_messages_list.addItem(
                f"[{ts_str(ts)}] {topic} QoS{qos} retain={int(bool(retain))}: {payload}"
            )
            # keep list small
            if self.live_messages_list.count() > 30:
                self.live_messages_list.takeItem(0)

    def _drain_pending_refresh(self):
        refreshed = False
        while True:
            try:
                _ = self.guiq["pending_refresh"].get_nowait()
            except Empty:
                break
            refreshed = True
        if refreshed:
            self.refresh_pending_view()

    def refresh_db_views(self):
        self.refresh_topics_history_view()
        self.refresh_pending_view()

    def refresh_topics_history_view(self):
        self.db_topics_list.clear()
        try:
            topics = self.broker.sql.list_topics_history()
        except Exception as e:
            self._append_log(f"DB list_topics_history error: {e}")
            topics = []
        for t in topics:
            self.db_topics_list.addItem(t)

    def refresh_pending_view(self):
        self.pending_list.clear()
        try:
            rows = self.broker.sql.list_pending(limit=250)
        except Exception as e:
            self._append_log(f"DB list_pending error: {e}")
            rows = []

        for client_id, packet_id, topic, payload, qos, direction, ts in rows:
            self.pending_list.addItem(
                f"[{ts_str(ts)}] {direction.upper()} client={client_id} pid={packet_id} "
                f"topic={topic} qos={qos} payload={payload}"
            )

    def _db_topic_selected(self):
        items = self.db_topics_list.selectedItems()
        if not items:
            return
        topic = items[0].text()
        self.db_last10_list.clear()
        try:
            rows = self.broker.sql.load_last_messages(topic, limit=10)
        except Exception as e:
            self._append_log(f"DB load_last_messages error: {e}")
            return

        # rows are newest-first; display oldest->newest
        for payload, qos, ts, retain in reversed(rows):
            self.db_last10_list.addItem(
                f"[{ts_str(ts)}] QoS{qos} retain={int(bool(retain))}: {payload}"
            )

    def _live_topic_selected(self):
        topic = self._selected_live_topic()
        if not topic:
            return
        self.live_topic_filter.setText(topic)
        self.live_messages_list.clear()

        # show last 10 from DB instantly
        try:
            rows = self.broker.sql.load_last_messages(topic, limit=10)
            for payload, qos, ts, retain in reversed(rows):
                self.live_messages_list.addItem(
                    f"[{ts_str(ts)}] {topic} QoS{qos} retain={int(bool(retain))}: {payload}"
                )
        except:
            pass

    def _selected_live_topic(self):
        items = self.topics_live_list.selectedItems()
        if not items:
            return None
        # line starts with "topic (count) -> ..."
        line = items[0].text()
        # topic is before " ("
        if " (" in line:
            return line.split(" (", 1)[0]
        return None

    def _append_log(self, text: str):
        now = datetime.datetime.now().strftime("%H:%M:%S")
        self.log_text.append(f"[{now}] {text}")


if __name__ == "__main__":
    app = QApplication(sys.argv)
    gui = BrokerGUI()
    gui.show()
    sys.exit(app.exec_())
