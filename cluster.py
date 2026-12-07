import json


def load_cluster(path):
    with open(path) as f:
        nodes = json.load(f)["nodes"]
    if not nodes:
        raise ValueError(f"{path}: no nodes listed")
    return nodes


def base_url(node):
    host = node["host"]
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    return f"http://{host}:{node['port']}"


def urls(nodes):
    return {nid: base_url(n) for nid, n in sorted(nodes.items())}
