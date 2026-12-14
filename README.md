# Distributed Raft Chat

A terminal chat application that uses a Raft cluster to replicate messages between nodes.

## Requirements

- `Python>3.11`
- `pip`

## Installation

From the project root:

```powershell
cd dis_sys_HU
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

## Configuration

Node addresses are stored in [dis_sys_HU/config.toml](dis_sys_HU/config.toml).

The default configuration starts three nodes on the local computer:

```toml
[peers.A]
host = "127.0.0.1"
port = 9001

[peers.B]
host = "127.0.0.1"
port = 9002

[peers.C]
host = "127.0.0.1"
port = 9003
```

Start a node by passing its ID as the command-line argument:

```powershell
python client.py A
```

Open a separate terminal for each node and run `python client.py B` and `python client.py C`.

Type a message and press Enter to send it. Enter `exit` to stop a node. Keep an odd number of nodes, such as 3 or 5, for reliable leader election.

## Adding new nodes

To add new node (e.g. Node D):

1. Choose an unused port, for example `9004`.
2. Add the node to `config.toml` on every node:

```toml
[peers.D]
host = "127.0.0.1"
port = 9004
```

3. Start the new node:

```powershell
python client.py D
```

For nodes on another computer, replace `127.0.0.1` with the computer's reachable IP address
