-- Phase 7 check: one row, space separated by the caller (psql -At -F ' ').
-- decisions_rows decisions_distinct decisions_dup_ids investigations_rows investigations_dup_ids investigations_orphans
-- The primary keys already forbid a second row, so the two dup columns must be 0 and are here to
-- prove it on real data. An orphan is an investigation with no suspicious decision.
SELECT
    (SELECT count(*) FROM decisions),
    (SELECT count(DISTINCT transaction_id) FROM decisions),
    (SELECT count(*) FROM (SELECT 1 FROM decisions GROUP BY transaction_id HAVING count(*) > 1) d),
    (SELECT count(*) FROM investigations),
    (SELECT count(*) FROM (SELECT 1 FROM investigations GROUP BY transaction_id HAVING count(*) > 1) i),
    (SELECT count(*) FROM investigations i LEFT JOIN decisions d USING (transaction_id) WHERE d.decision IS DISTINCT FROM 'suspicious');
