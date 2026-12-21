"""Resolve the documented Render -> Cloudflare -> fleet ingress chain."""
import ipaddress

RENDER = tuple(ipaddress.ip_network(n) for n in (
    '127.0.0.0/8', '10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16', '::1/128'))
# The actual Render edge hops observed in production were 172.71.146.24 and
# 172.71.150.145, in Cloudflare's published 172.64.0.0/13 network.
# Strip ONE public CDN edge only: recursively trusting CDN hops would let a
# caller behind another CDN hop supply an earlier false client address.
EDGE = ipaddress.ip_network('172.64.0.0/13')


def verified_peer(peer, forwarded):
    def parse(value):
        if '%' in value or '/' in value:
            raise ValueError('Invalid source address')
        ip = ipaddress.ip_address(value.strip())
        return ip.ipv4_mapped if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped else ip
    def render(ip):
        return any(ip.version == n.version and ip in n for n in RENDER)
    try:
        ip = parse(str(peer or ''))
        if not render(ip):
            return str(ip)
        if not forwarded or len(str(forwarded)) > 2048:
            return None
        raw = str(forwarded).split(',')
        if len(raw) > 32:
            return None
        hops = [parse(value) for value in raw]
        while hops and render(hops[-1]):
            hops.pop()
        if not hops:
            return None
        edge = hops.pop()
        if edge.version == 4 and edge in EDGE:
            return str(hops[-1]) if hops else None
        return str(edge)
    except ValueError:
        return None
