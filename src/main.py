"""
NOAA precipitation ingester entry point.

Pull a month of PRECIP_15 observations from the NOAA CDO API, normalize them,
and write the results to the Iceberg table. Designed to be idempotent — re-
running for the same month must not duplicate rows.

Usage:
    python -m main --month 2010-01
"""
import argparse
import logging
import os

from ingester import Ingester


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="NOAA PRECIP_15 ingester")
    parser.add_argument(
        "--month",
        required=True,
        help="Target month, YYYY-MM (e.g. 2010-01)",
    )
    parser.add_argument(
        "--location",
        default=None,
        help="Optional NOAA locationid to scope the load, e.g. FIPS:37 (North "
             "Carolina). Omit for a nationwide load (default).",
    )
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    args = parse_args()
    token = os.environ["NOAA_TOKEN"]
    Ingester(token=token).run(month=args.month, location=args.location)


if __name__ == "__main__":
    main()
