import argparse
import json
import socket
import sys

from .service import FRAME_LIMIT, error, receive, send, serve
from .tree import Error


def client(port):
    with socket.create_connection(('127.0.0.1', port), timeout=5) as sock:
        while line := sys.stdin.buffer.readline(FRAME_LIMIT+2):
            if len(line.rstrip(b'\r\n')) > FRAME_LIMIT:
                while not line.endswith(b'\n') and len(line) == FRAME_LIMIT+2:
                    line = sys.stdin.buffer.readline(FRAME_LIMIT+2)
                print(json.dumps(error('frame_size')), flush=True)
                continue
            try:
                request = json.loads(line)
                if type(request) is not dict:
                    raise ValueError
                json.dumps(request, allow_nan=False)
            except (ValueError, RecursionError):
                print(json.dumps(error('invalid_json')), flush=True)
                continue
            try:
                send(sock, request)
                answer = receive(sock, idle=17)
                if answer is None:
                    raise EOFError
            except Error as exc:
                answer = error(exc)
            except (OSError, EOFError):
                durable = request.get('op') in ('apply', 'compact', 'claim', 'settle', 'return')
                print(json.dumps(error('result_unknown' if durable else 'connection_lost')), flush=True)
                return 1
            print(json.dumps(answer), flush=True)
    return 0


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest='command', required=True)
    server = commands.add_parser('serve')
    server.add_argument('--dir', required=True)
    server.add_argument('--port', required=True, type=int)
    peer = commands.add_parser('client')
    peer.add_argument('--port', required=True, type=int)
    args = parser.parse_args()
    if not 0 <= args.port <= 65535 or (args.command == 'client' and not args.port):
        parser.error('invalid port')
    try:
        if args.command == 'serve':
            return serve(args.dir, args.port)
        return client(args.port)
    except (Error, OSError) as exc:
        print(json.dumps(error(exc)), file=sys.stderr, flush=True)
        return 1


if __name__ == '__main__':
    sys.exit(main())
