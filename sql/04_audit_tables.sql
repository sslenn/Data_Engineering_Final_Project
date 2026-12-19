-- Pipeline audit & data quality logging tables

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id          BIGSERIAL PRIMARY KEY,
    dag_id          VARCHAR(100) NOT NULL,
    run_status      VARCHAR(30) NOT NULL,       -- RUNNING | SUCCESS | FAILED
    started_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at     TIMESTAMP,
    notes           TEXT
);

CREATE TABLE IF NOT EXISTS dq_audit_log (
    audit_id        BIGSERIAL PRIMARY KEY,
    stage_name      VARCHAR(60) NOT NULL,       -- raw_validation | spark_clean | warehouse_load
    source_name     VARCHAR(40) NOT NULL,
    check_name      VARCHAR(100) NOT NULL,
    rows_checked    INT NOT NULL DEFAULT 0,
    rows_passed     INT NOT NULL DEFAULT 0,
    rows_rejected   INT NOT NULL DEFAULT 0,
    status          VARCHAR(20) NOT NULL,       -- PASS | FAIL | WARN
    details         TEXT,
    checked_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
