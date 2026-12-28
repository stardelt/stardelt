-- The pipeline flow view filters lineage by pipeline job and window
-- (stardelt/stardelt#4128). Both reads are bounded by an index instead of a scan.
CREATE INDEX lineage_edges_job_time_idx ON lineage_edges (job_namespace, job_name, event_time);
CREATE INDEX lineage_reads_job_day_idx ON lineage_reads (job_namespace, job_name, day);
