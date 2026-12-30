-- Copyright (c) 2026 Microbus LLC and various contributors
-- 
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
-- 
-- 	http://www.apache.org/licenses/LICENSE-2.0
-- 
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- DRIVER: mysql mariadb
CREATE TABLE IF NOT EXISTS dwarf_steps (
    step_id           BIGINT       NOT NULL AUTO_INCREMENT,
    flow_id           BIGINT       NOT NULL,
    step_depth        INT          NOT NULL,
    step_token        VARCHAR(16)  NOT NULL,
    task_name         VARCHAR(512) NOT NULL,
    task_url          VARCHAR(512) NOT NULL,
    state             LONGTEXT     NOT NULL DEFAULT ('{}'),
    state_bytes       INT          NOT NULL DEFAULT 0,
    changes           LONGTEXT     NOT NULL DEFAULT ('{}'),
    changes_bytes     INT          NOT NULL DEFAULT 0,
    interrupt_name    VARCHAR(512) NOT NULL DEFAULT '',
    interrupt_payload LONGTEXT     NOT NULL DEFAULT ('{}'),
    interrupt_payload_bytes INT    NOT NULL DEFAULT 0,
    state_refs        LONGTEXT     NOT NULL DEFAULT ('{}'),
    lineage_changes   LONGTEXT     NOT NULL DEFAULT ('[]'),
    payload_deferrals INT          NOT NULL DEFAULT 0,
    status            VARCHAR(16)  NOT NULL,
    error             TEXT         NOT NULL DEFAULT (''),
    time_budget_ms    INT          NOT NULL,
    attempt           INT          NOT NULL DEFAULT 0,
    redeliveries      INT          NOT NULL DEFAULT 0,
    lineage_id        BIGINT       NOT NULL DEFAULT 0,
    cohort_size       INT          NOT NULL DEFAULT 0,
    cohort_arrivals   INT          NOT NULL DEFAULT 0,
    cohort_failures   INT          NOT NULL DEFAULT 0,
    cohort_cancellations INT       NOT NULL DEFAULT 0,
    fan_out_ordinal   INT          NOT NULL DEFAULT 0,
    predecessor_id    BIGINT       NOT NULL DEFAULT 0,
    successor_id      BIGINT       NOT NULL DEFAULT 0,
    branch_exit       SMALLINT     NOT NULL DEFAULT 0,
    fan_in_step_id    BIGINT       NOT NULL DEFAULT 0,
    priority          INT          NOT NULL DEFAULT 5,
    fairness_key      VARCHAR(256) NOT NULL DEFAULT '',
    fairness_weight   INT          NOT NULL DEFAULT 1000,
    interrupt_done    TINYINT      NOT NULL DEFAULT 0,
    resume_data       LONGTEXT     NOT NULL DEFAULT ('{}'),
    resume_data_bytes INT          NOT NULL DEFAULT 0,
    subgraph_done     TINYINT      NOT NULL DEFAULT 0,
    subgraph_result   LONGTEXT     NOT NULL DEFAULT ('{}'),
    subgraph_result_bytes INT      NOT NULL DEFAULT 0,
    subgraph_error    LONGTEXT     NOT NULL DEFAULT ('{}'),
    parked            TINYINT      NOT NULL DEFAULT 0,
    parked_child_flow_id BIGINT    NOT NULL DEFAULT 0,
    cancelling        TINYINT      NOT NULL DEFAULT 0,
    advancing         TINYINT      NOT NULL DEFAULT 0,
    advance_goto      VARCHAR(512) NOT NULL DEFAULT '',
    advance_sleep_until DATETIME(3) NOT NULL DEFAULT NOW_UTC(),
    advance_on_error  TINYINT      NOT NULL DEFAULT 0,
    not_before        DATETIME(3)  NOT NULL DEFAULT NOW_UTC(),
    lease_expires     DATETIME(3)  NOT NULL DEFAULT NOW_UTC(),
    lease_seq         BIGINT       NOT NULL DEFAULT 0,
    engine_id         BIGINT       NOT NULL DEFAULT 0,
    run_id            BIGINT       NOT NULL DEFAULT 0,
    flow_created_hour INT          NOT NULL,
    created_at        DATETIME(3)  NOT NULL DEFAULT NOW_UTC(),
    started_at        DATETIME(3)  NOT NULL DEFAULT NOW_UTC(),
    updated_at        DATETIME(3)  NOT NULL DEFAULT NOW_UTC(),
    interrupted_at    DATETIME(3)  NOT NULL DEFAULT '9999-12-31 23:59:59',
    interrupted_flow_id BIGINT     NOT NULL DEFAULT 0,
    PRIMARY KEY (step_id),
    INDEX idx_dwarf_steps_flow_id (flow_id, step_id),
    INDEX idx_dwarf_steps_interrupted (interrupted_flow_id, interrupted_at),
    INDEX idx_dwarf_steps_interrupt_name (flow_id, interrupt_name),
    INDEX idx_dwarf_steps_exits (flow_id, lineage_id, branch_exit, fan_out_ordinal, step_id),
    INDEX idx_dwarf_steps_selection (status, parked, priority, fairness_key, created_at, step_id, not_before, lease_expires, fairness_weight, lineage_id),
    INDEX idx_dwarf_steps_due (status, parked, priority, not_before, fairness_key, created_at, step_id, lease_expires, fairness_weight, lineage_id),
    INDEX idx_dwarf_steps_sleepers (status, parked, not_before)
);

-- DRIVER: mysql mariadb
ALTER TABLE dwarf_steps CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;

-- DRIVER: pgx
CREATE TABLE IF NOT EXISTS dwarf_steps (
    step_id           BIGSERIAL        NOT NULL,
    flow_id           BIGINT           NOT NULL,
    step_depth        INT              NOT NULL,
    step_token        VARCHAR(16) COLLATE "C" NOT NULL,
    task_name         VARCHAR(512) COLLATE "C" NOT NULL,
    task_url          VARCHAR(512) COLLATE "C" NOT NULL,
    state             TEXT             NOT NULL DEFAULT '{}',
    state_bytes       INT              NOT NULL DEFAULT 0,
    changes           TEXT             NOT NULL DEFAULT '{}',
    changes_bytes     INT              NOT NULL DEFAULT 0,
    interrupt_name    VARCHAR(512) COLLATE "C" NOT NULL DEFAULT '',
    interrupt_payload TEXT             NOT NULL DEFAULT '{}',
    interrupt_payload_bytes INT        NOT NULL DEFAULT 0,
    state_refs        TEXT             NOT NULL DEFAULT '{}',
    lineage_changes   TEXT             NOT NULL DEFAULT '[]',
    payload_deferrals INT              NOT NULL DEFAULT 0,
    status            VARCHAR(16) COLLATE "C" NOT NULL,
    error             TEXT             NOT NULL DEFAULT '',
    time_budget_ms    INT              NOT NULL,
    attempt           INT              NOT NULL DEFAULT 0,
    redeliveries      INT              NOT NULL DEFAULT 0,
    lineage_id        BIGINT           NOT NULL DEFAULT 0,
    cohort_size       INT              NOT NULL DEFAULT 0,
    cohort_arrivals   INT              NOT NULL DEFAULT 0,
    cohort_failures   INT              NOT NULL DEFAULT 0,
    cohort_cancellations INT           NOT NULL DEFAULT 0,
    fan_out_ordinal   INT              NOT NULL DEFAULT 0,
    predecessor_id    BIGINT           NOT NULL DEFAULT 0,
    successor_id      BIGINT           NOT NULL DEFAULT 0,
    branch_exit       SMALLINT         NOT NULL DEFAULT 0,
    fan_in_step_id    BIGINT           NOT NULL DEFAULT 0,
    priority          INT              NOT NULL DEFAULT 5,
    fairness_key      VARCHAR(256) COLLATE "C" NOT NULL DEFAULT '',
    fairness_weight   INT              NOT NULL DEFAULT 1000,
    interrupt_done    SMALLINT         NOT NULL DEFAULT 0,
    resume_data       TEXT             NOT NULL DEFAULT '{}',
    resume_data_bytes INT              NOT NULL DEFAULT 0,
    subgraph_done     SMALLINT         NOT NULL DEFAULT 0,
    subgraph_result   TEXT             NOT NULL DEFAULT '{}',
    subgraph_result_bytes INT          NOT NULL DEFAULT 0,
    subgraph_error    TEXT             NOT NULL DEFAULT '{}',
    parked            SMALLINT         NOT NULL DEFAULT 0,
    parked_child_flow_id BIGINT        NOT NULL DEFAULT 0,
    cancelling        SMALLINT         NOT NULL DEFAULT 0,
    advancing         SMALLINT         NOT NULL DEFAULT 0,
    advance_goto      VARCHAR(512) COLLATE "C" NOT NULL DEFAULT '',
    advance_sleep_until TIMESTAMP(3)   NOT NULL DEFAULT NOW_UTC(),
    advance_on_error  SMALLINT         NOT NULL DEFAULT 0,
    not_before        TIMESTAMP(3)     NOT NULL DEFAULT NOW_UTC(),
    lease_expires     TIMESTAMP(3)     NOT NULL DEFAULT NOW_UTC(),
    lease_seq         BIGINT           NOT NULL DEFAULT 0,
    engine_id         BIGINT           NOT NULL DEFAULT 0,
    run_id            BIGINT           NOT NULL DEFAULT 0,
    flow_created_hour INT              NOT NULL,
    created_at        TIMESTAMP(3)     NOT NULL DEFAULT NOW_UTC(),
    started_at        TIMESTAMP(3)     NOT NULL DEFAULT NOW_UTC(),
    updated_at        TIMESTAMP(3)     NOT NULL DEFAULT NOW_UTC(),
    interrupted_at    TIMESTAMP(3)     NOT NULL DEFAULT '9999-12-31 23:59:59',
    interrupted_flow_id BIGINT         NOT NULL DEFAULT 0,
    PRIMARY KEY (step_id)
);

-- DRIVER: pgx
CREATE INDEX idx_dwarf_steps_flow_id ON dwarf_steps (flow_id, step_id);

-- DRIVER: pgx
CREATE INDEX idx_dwarf_steps_selection ON dwarf_steps (status, parked, priority, fairness_key, created_at, step_id) INCLUDE (not_before, lease_expires, fairness_weight, lineage_id) WHERE status IN ('pending', 'running');

-- DRIVER: pgx
CREATE INDEX idx_dwarf_steps_due ON dwarf_steps (parked, priority, not_before) INCLUDE (fairness_key, created_at, step_id, lease_expires, fairness_weight) WHERE status = 'pending' AND step_id <> 0;

-- DRIVER: pgx
CREATE INDEX idx_dwarf_steps_sleepers ON dwarf_steps (not_before) INCLUDE (step_id) WHERE status = 'pending' AND parked = 2;

-- DRIVER: pgx
CREATE INDEX idx_dwarf_steps_interrupted ON dwarf_steps (flow_id, updated_at, step_id) WHERE status = 'interrupted';

-- DRIVER: pgx
CREATE INDEX idx_dwarf_steps_interrupt_name ON dwarf_steps (flow_id, interrupt_name) WHERE interrupt_name <> '';

-- DRIVER: pgx
CREATE INDEX idx_dwarf_steps_exits ON dwarf_steps (flow_id, lineage_id, branch_exit, fan_out_ordinal, step_id) WHERE branch_exit = 1;

-- DRIVER: pgx
ALTER TABLE dwarf_steps SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_insert_scale_factor = 0.01, autovacuum_analyze_scale_factor = 0.01, autovacuum_vacuum_cost_delay = 0, vacuum_truncate = false, toast.autovacuum_vacuum_scale_factor = 0.01, toast.autovacuum_vacuum_insert_scale_factor = 0.01, toast.autovacuum_vacuum_cost_delay = 0, toast.vacuum_truncate = false);

-- DRIVER: mssql
CREATE TABLE dwarf_steps (
    step_id           BIGINT        NOT NULL IDENTITY(1,1),
    flow_id           BIGINT        NOT NULL,
    step_depth        INT           NOT NULL,
    step_token        NVARCHAR(16) COLLATE Latin1_General_100_BIN2  NOT NULL,
    task_name         NVARCHAR(512) COLLATE Latin1_General_100_BIN2 NOT NULL,
    task_url          NVARCHAR(512) COLLATE Latin1_General_100_BIN2 NOT NULL,
    state             VARBINARY(MAX) NOT NULL DEFAULT 0x7B7D,
    state_bytes       INT            NOT NULL DEFAULT 0,
    changes           VARBINARY(MAX) NOT NULL DEFAULT 0x7B7D,
    changes_bytes     INT            NOT NULL DEFAULT 0,
    interrupt_name    NVARCHAR(512) COLLATE Latin1_General_100_BIN2 NOT NULL DEFAULT '',
    interrupt_payload VARBINARY(MAX) NOT NULL DEFAULT 0x7B7D,
    interrupt_payload_bytes INT      NOT NULL DEFAULT 0,
    state_refs        VARBINARY(MAX) NOT NULL DEFAULT 0x7B7D,
    lineage_changes   VARBINARY(MAX) NOT NULL DEFAULT 0x5B5D,
    payload_deferrals INT           NOT NULL DEFAULT 0,
    status            NVARCHAR(16) COLLATE Latin1_General_100_BIN2  NOT NULL,
    error             NVARCHAR(MAX) COLLATE Latin1_General_100_BIN2 NOT NULL DEFAULT '',
    time_budget_ms    INT           NOT NULL,
    attempt           INT           NOT NULL DEFAULT 0,
    redeliveries      INT           NOT NULL DEFAULT 0,
    lineage_id        BIGINT        NOT NULL DEFAULT 0,
    cohort_size       INT           NOT NULL DEFAULT 0,
    cohort_arrivals   INT           NOT NULL DEFAULT 0,
    cohort_failures   INT           NOT NULL DEFAULT 0,
    cohort_cancellations INT        NOT NULL DEFAULT 0,
    fan_out_ordinal   INT           NOT NULL DEFAULT 0,
    predecessor_id    BIGINT        NOT NULL DEFAULT 0,
    successor_id      BIGINT        NOT NULL DEFAULT 0,
    branch_exit       SMALLINT      NOT NULL DEFAULT 0,
    fan_in_step_id    BIGINT        NOT NULL DEFAULT 0,
    priority          INT           NOT NULL DEFAULT 5,
    fairness_key      NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL DEFAULT '',
    fairness_weight   INT           NOT NULL DEFAULT 1000,
    interrupt_done    TINYINT       NOT NULL DEFAULT 0,
    resume_data       VARBINARY(MAX) NOT NULL DEFAULT 0x7B7D,
    resume_data_bytes INT            NOT NULL DEFAULT 0,
    subgraph_done     TINYINT       NOT NULL DEFAULT 0,
    subgraph_result   VARBINARY(MAX) NOT NULL DEFAULT 0x7B7D,
    subgraph_result_bytes INT        NOT NULL DEFAULT 0,
    subgraph_error    VARBINARY(MAX) NOT NULL DEFAULT 0x7B7D,
    parked            TINYINT       NOT NULL DEFAULT 0,
    parked_child_flow_id BIGINT     NOT NULL DEFAULT 0,
    cancelling        TINYINT       NOT NULL DEFAULT 0,
    advancing         TINYINT       NOT NULL DEFAULT 0,
    advance_goto      NVARCHAR(512) COLLATE Latin1_General_100_BIN2 NOT NULL DEFAULT '',
    advance_sleep_until DATETIME2(3) NOT NULL DEFAULT NOW_UTC(),
    advance_on_error  TINYINT       NOT NULL DEFAULT 0,
    not_before        DATETIME2(3)  NOT NULL DEFAULT NOW_UTC(),
    lease_expires     DATETIME2(3)  NOT NULL DEFAULT NOW_UTC(),
    lease_seq         BIGINT        NOT NULL DEFAULT 0,
    engine_id         BIGINT        NOT NULL DEFAULT 0,
    run_id            BIGINT        NOT NULL DEFAULT 0,
    flow_created_hour INT           NOT NULL,
    created_at        DATETIME2(3)  NOT NULL DEFAULT NOW_UTC(),
    started_at        DATETIME2(3)  NOT NULL DEFAULT NOW_UTC(),
    updated_at        DATETIME2(3)  NOT NULL DEFAULT NOW_UTC(),
    interrupted_at    DATETIME2(3)  NOT NULL DEFAULT '9999-12-31 23:59:59',
    interrupted_flow_id BIGINT      NOT NULL DEFAULT 0,
    PRIMARY KEY (step_id)
);

-- DRIVER: mssql
CREATE INDEX idx_dwarf_steps_flow_id ON dwarf_steps (flow_id);

-- DRIVER: mssql
CREATE INDEX idx_dwarf_steps_selection ON dwarf_steps (status, parked, priority, fairness_key, created_at, step_id) INCLUDE (not_before, lease_expires, fairness_weight, lineage_id) WHERE status IN ('pending', 'running');

-- DRIVER: mssql
CREATE INDEX idx_dwarf_steps_due ON dwarf_steps (status, parked, priority, not_before) INCLUDE (fairness_key, created_at, step_id, lease_expires, fairness_weight) WHERE status = 'pending' AND step_id <> 0;

-- DRIVER: mssql
CREATE INDEX idx_dwarf_steps_sleepers ON dwarf_steps (not_before) INCLUDE (status, parked) WHERE status = 'pending' AND parked = 2;

-- DRIVER: mssql
CREATE INDEX idx_dwarf_steps_interrupted ON dwarf_steps (flow_id, updated_at) WHERE status = 'interrupted';

-- DRIVER: mssql
CREATE INDEX idx_dwarf_steps_interrupt_name ON dwarf_steps (flow_id, interrupt_name) WHERE interrupt_name <> '';

-- DRIVER: mssql
CREATE INDEX idx_dwarf_steps_exits ON dwarf_steps (flow_id, lineage_id, branch_exit, fan_out_ordinal, step_id) WHERE branch_exit = 1;

-- DRIVER: sqlite
CREATE TABLE IF NOT EXISTS dwarf_steps (
    step_id           INTEGER  NOT NULL PRIMARY KEY AUTOINCREMENT,
    flow_id           INTEGER  NOT NULL,
    step_depth        INTEGER  NOT NULL,
    step_token        TEXT     NOT NULL,
    task_name         TEXT     NOT NULL,
    task_url          TEXT     NOT NULL,
    state             TEXT     NOT NULL DEFAULT '{}',
    state_bytes       INTEGER  NOT NULL DEFAULT 0,
    changes           TEXT     NOT NULL DEFAULT '{}',
    changes_bytes     INTEGER  NOT NULL DEFAULT 0,
    interrupt_name    TEXT     NOT NULL DEFAULT '',
    interrupt_payload TEXT     NOT NULL DEFAULT '{}',
    interrupt_payload_bytes INTEGER NOT NULL DEFAULT 0,
    state_refs        TEXT     NOT NULL DEFAULT '{}',
    lineage_changes   TEXT     NOT NULL DEFAULT '[]',
    payload_deferrals INTEGER  NOT NULL DEFAULT 0,
    status            TEXT     NOT NULL,
    error             TEXT     NOT NULL DEFAULT '',
    time_budget_ms    INTEGER  NOT NULL,
    attempt           INTEGER  NOT NULL DEFAULT 0,
    redeliveries      INTEGER  NOT NULL DEFAULT 0,
    lineage_id        INTEGER  NOT NULL DEFAULT 0,
    cohort_size       INTEGER  NOT NULL DEFAULT 0,
    cohort_arrivals   INTEGER  NOT NULL DEFAULT 0,
    cohort_failures   INTEGER  NOT NULL DEFAULT 0,
    cohort_cancellations INTEGER NOT NULL DEFAULT 0,
    fan_out_ordinal   INTEGER  NOT NULL DEFAULT 0,
    predecessor_id    INTEGER  NOT NULL DEFAULT 0,
    successor_id      INTEGER  NOT NULL DEFAULT 0,
    branch_exit       INTEGER  NOT NULL DEFAULT 0,
    fan_in_step_id    INTEGER  NOT NULL DEFAULT 0,
    priority          INTEGER  NOT NULL DEFAULT 5,
    fairness_key      TEXT     NOT NULL DEFAULT '',
    fairness_weight   INTEGER  NOT NULL DEFAULT 1000,
    interrupt_done    INTEGER  NOT NULL DEFAULT 0,
    resume_data       TEXT     NOT NULL DEFAULT '{}',
    resume_data_bytes INTEGER  NOT NULL DEFAULT 0,
    subgraph_done     INTEGER  NOT NULL DEFAULT 0,
    subgraph_result   TEXT     NOT NULL DEFAULT '{}',
    subgraph_result_bytes INTEGER NOT NULL DEFAULT 0,
    subgraph_error    TEXT     NOT NULL DEFAULT '{}',
    parked            INTEGER  NOT NULL DEFAULT 0,
    parked_child_flow_id INTEGER NOT NULL DEFAULT 0,
    cancelling        INTEGER  NOT NULL DEFAULT 0,
    advancing         INTEGER  NOT NULL DEFAULT 0,
    advance_goto      TEXT     NOT NULL DEFAULT '',
    advance_sleep_until DATETIME NOT NULL DEFAULT NOW_UTC(),
    advance_on_error  INTEGER  NOT NULL DEFAULT 0,
    not_before        DATETIME NOT NULL DEFAULT NOW_UTC(),
    lease_expires     DATETIME NOT NULL DEFAULT NOW_UTC(),
    lease_seq         INTEGER  NOT NULL DEFAULT 0,
    engine_id         INTEGER  NOT NULL DEFAULT 0,
    run_id            INTEGER  NOT NULL DEFAULT 0,
    flow_created_hour INTEGER  NOT NULL,
    created_at        DATETIME NOT NULL DEFAULT NOW_UTC(),
    started_at        DATETIME NOT NULL DEFAULT NOW_UTC(),
    updated_at        DATETIME NOT NULL DEFAULT NOW_UTC(),
    interrupted_at    DATETIME NOT NULL DEFAULT '9999-12-31 23:59:59.000',
    interrupted_flow_id INTEGER NOT NULL DEFAULT 0
);

-- DRIVER: sqlite
CREATE INDEX idx_dwarf_steps_flow_id ON dwarf_steps (flow_id, step_id);

-- DRIVER: sqlite
CREATE INDEX idx_dwarf_steps_selection ON dwarf_steps (status, parked, priority, fairness_key, created_at, step_id, not_before, lease_expires, fairness_weight, lineage_id) WHERE status IN ('pending', 'running');

-- DRIVER: sqlite
CREATE INDEX idx_dwarf_steps_due ON dwarf_steps (parked, priority, not_before, fairness_key, created_at, step_id, lease_expires, fairness_weight, lineage_id) WHERE status = 'pending' AND step_id <> 0;

-- DRIVER: sqlite
CREATE INDEX idx_dwarf_steps_sleepers ON dwarf_steps (not_before) WHERE status = 'pending' AND parked = 2;

-- DRIVER: sqlite
CREATE INDEX idx_dwarf_steps_interrupted ON dwarf_steps (flow_id, updated_at, step_id) WHERE status = 'interrupted';

-- DRIVER: sqlite
CREATE INDEX idx_dwarf_steps_interrupt_name ON dwarf_steps (flow_id, interrupt_name) WHERE interrupt_name <> '';

-- DRIVER: sqlite
CREATE INDEX idx_dwarf_steps_exits ON dwarf_steps (flow_id, lineage_id, branch_exit, fan_out_ordinal, step_id) WHERE branch_exit = 1;
