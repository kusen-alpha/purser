"""Console entry point: start the Purser service."""

from __future__ import annotations

import argparse


def _serve(args: argparse.Namespace) -> None:
    from purser.ui.server import serve

    serve(
        host=args.host,
        port=args.port,
        storage=args.storage,
        sqlite_path=args.sqlite_path,
        coordination=args.coordination,
        redis_url=args.redis_url,
        mysql_url=args.mysql_url,
        audit_path=args.audit_path,
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="purser", description="启动 Purser 服务")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("serve", help="启动服务")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--storage", choices=["memory", "sqlite", "mysql"], default=None)
    p.add_argument("--sqlite-path", default=None)
    p.add_argument("--coordination", choices=["memory", "redis"], default=None)
    p.add_argument("--redis-url", default=None)
    p.add_argument("--mysql-url", default=None)
    p.add_argument("--audit-path", default=None)
    p.set_defaults(fn=_serve)
    return parser


def main(argv: list[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
