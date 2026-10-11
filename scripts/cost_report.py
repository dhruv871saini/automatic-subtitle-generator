"""Per-job cost and VAD savings from usage_events.

    python scripts/cost_report.py              # latest 50 jobs
    python scripts/cost_report.py --limit 200
    python scripts/cost_report.py --job-id <uuid>
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import psycopg  # noqa: E402
from psycopg.rows import dict_row  # noqa: E402

from app.config import get_settings  # noqa: E402

REPORT_SQL = """
SELECT j.id, j.status, j.vad_enabled, j.created_at,
       coalesce(sum(u.cost), 0)                                          AS total_cost,
       coalesce(sum(u.cost) FILTER (WHERE u.step = 'stt'), 0)            AS stt_cost,
       coalesce(sum(u.cost) FILTER (WHERE u.step LIKE 'translate:%%'), 0) AS translate_cost,
       sum(u.quantity) FILTER (WHERE u.step = 'stt')                     AS seconds_sent,
       max((u.meta->>'original_seconds')::numeric) FILTER (WHERE u.step = 'stt') AS original_seconds,
       sum(u.quantity) FILTER (WHERE u.step LIKE 'translate:%%')          AS chars_translated,
       max(u.unit_price) FILTER (WHERE u.step = 'stt')                   AS stt_unit_price
FROM jobs j
LEFT JOIN usage_events u ON u.job_id = j.id
WHERE (%(job_id)s::uuid IS NULL OR j.id = %(job_id)s::uuid)
GROUP BY j.id
ORDER BY j.created_at DESC
LIMIT %(limit)s
"""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--job-id", default=None)
    parser.add_argument("--limit", type=int, default=50)
    args = parser.parse_args()

    with psycopg.connect(get_settings().DATABASE_URL, row_factory=dict_row) as conn:
        rows = conn.execute(REPORT_SQL, {"job_id": args.job_id, "limit": args.limit}).fetchall()

    header = f"{'job_id':36}  {'status':8}  {'vad':3}  {'orig_s':>8}  {'sent_s':>8}  {'saved':>6}  " \
             f"{'stt_inr':>8}  {'saved_inr':>9}  {'chars':>7}  {'trans_inr':>9}  {'total_inr':>9}"
    print(header)
    print("-" * len(header))
    totals = {"total": 0.0, "saved": 0.0}
    for r in rows:
        orig = float(r["original_seconds"] or 0)
        sent = float(r["seconds_sent"] or 0)
        saved_ratio = (1 - sent / orig) if orig else 0.0
        saved_inr = (orig - sent) * float(r["stt_unit_price"] or 0)
        totals["total"] += float(r["total_cost"])
        totals["saved"] += saved_inr
        print(
            f"{str(r['id']):36}  {r['status']:8}  {'on' if r['vad_enabled'] else 'off':3}  "
            f"{orig:8.1f}  {sent:8.1f}  {saved_ratio:6.1%}  {float(r['stt_cost']):8.3f}  "
            f"{saved_inr:9.3f}  {int(r['chars_translated'] or 0):7d}  "
            f"{float(r['translate_cost']):9.3f}  {float(r['total_cost']):9.3f}"
        )
    print("-" * len(header))
    print(f"{len(rows)} jobs, total {totals['total']:.3f} INR, VAD saved {totals['saved']:.3f} INR")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
