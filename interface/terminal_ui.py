
from rich.console import Console
from rich.layout import Layout
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
from rich.live import Live
from rich.box import ROUNDED
import threading


class TerminalUI:
    def __init__(self, chat_service):
        self.chat = chat_service
        self.console = Console()

    def render_users(self):
        table = Table(
            show_header=False,
            box=None,
            expand=True,
            padding=(1, 1),
        )

        table.add_column("Node", ratio=1)
        table.add_column("Status", justify="right")

        for user in self.chat.get_users():
            if user["status"] == "ONLINE":
                status = "[bold green]● Online[/bold green]"
            else:
                status = "[bold red]● Offline[/bold red]"

            table.add_row(
                f"[bold white]Node {user['id']}[/bold white]",
                status,
            )

        return Panel(
            table,
            border_style="cyan",
            box=ROUNDED,
        )

    def render_chat(self):
        output = Text()
        messages = self.chat.get_messages()
        local_node_id = self.chat.raft_node.state.node_id

        for message in messages[-8:]:
            sender = message["sender"]
            content = message["content"]

            if sender == local_node_id:
                output.append(
                    "  You\n",
                    style="bold cyan",
                )
            else:
                output.append(
                    f"  Node {sender}\n",
                    style="bold green",
                )

            output.append(
                f"  {content}\n\n",
                style="white",
            )

        return Panel(
            output,
            border_style="cyan",
            box=ROUNDED,
            padding=(1, 2),
        )

    def render_cluster_status(self):
        state = self.chat.raft_node.state
        leader = f"Node {state.leader_id}" if state.leader_id else "Unknown"
        status = Text()
        status.append("Leader: ", style="bold")
        status.append(leader, style="bold cyan")
        status.append("    Term: ", style="bold")
        status.append(str(state.current_term), style="bold yellow")

        return Panel(
            status,
            border_style="magenta",
            box=ROUNDED,
        )

    def render(self):
        layout = Layout()
        layout.split_column(
            Layout(
                self.render_cluster_status(),
                name="cluster_status",
                size=3,
            ),
            Layout(name="main"),
        )
        layout["main"].split_row(

            Layout(
                self.render_users(),
                name="users",
                ratio=1,
                minimum_size=20,
            ),

            Layout(
                self.render_chat(),
                name="chat",
                ratio=4,
            ),
        )
        return layout


    def run(self):
        with Live(
            self.render(),
            console=self.console,
            screen=True,
            refresh_per_second=4,
            auto_refresh=False,
        ) as live:
            stop_refresh = threading.Event()
            pause_refresh = threading.Event()
            refresh_lock = threading.Lock()

            def refresh_live_view():
                while not stop_refresh.is_set():
                    with refresh_lock:
                        if not pause_refresh.is_set():
                            live.update(self.render(), refresh=True)
                    stop_refresh.wait(0.25)

            refresh_thread = threading.Thread(
                target=refresh_live_view,
                name="terminal-ui-refresh",
                daemon=True,
            )
            refresh_thread.start()

            try:
                while True:
                    with refresh_lock:
                        pause_refresh.set()
                    try:
                        message = self.console.input(
                            "[bold cyan]›[/bold cyan] "
                        )
                    finally:
                        with refresh_lock:
                            pause_refresh.clear()

                    if message.strip().lower() in {"quit", "exit"}:
                        break
                    self.chat.send_message(message)
            finally:
                stop_refresh.set()
                refresh_thread.join()
