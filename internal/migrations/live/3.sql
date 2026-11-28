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
CREATE TABLE IF NOT EXISTS dwarf_peers (
    engine_id     BIGINT      NOT NULL,
    run_id        BIGINT      NOT NULL DEFAULT 0,
    seen_at       DATETIME(3) NOT NULL DEFAULT NOW_UTC(),
    joined_at     DATETIME(3) NOT NULL DEFAULT NOW_UTC(),
    ordering_seq  BIGINT      NOT NULL,
    dispatched_at DATETIME(3) NOT NULL DEFAULT '2000-01-01 00:00:00',
    working       SMALLINT    NOT NULL DEFAULT 1,
    draining      SMALLINT    NOT NULL DEFAULT 0,
    rtt_us        BIGINT      NOT NULL DEFAULT 0,
    PRIMARY KEY (engine_id)
);

-- DRIVER: pgx
CREATE TABLE IF NOT EXISTS dwarf_peers (
    engine_id     BIGINT      NOT NULL,
    run_id        BIGINT      NOT NULL DEFAULT 0,
    seen_at       TIMESTAMP(3) NOT NULL DEFAULT NOW_UTC(),
    joined_at     TIMESTAMP(3) NOT NULL DEFAULT NOW_UTC(),
    ordering_seq  BIGINT      NOT NULL,
    dispatched_at TIMESTAMP(3) NOT NULL DEFAULT '2000-01-01 00:00:00',
    working       SMALLINT    NOT NULL DEFAULT 1,
    draining      SMALLINT    NOT NULL DEFAULT 0,
    rtt_us        BIGINT      NOT NULL DEFAULT 0,
    PRIMARY KEY (engine_id)
);

-- DRIVER: mssql
CREATE TABLE dwarf_peers (
    engine_id     BIGINT       NOT NULL,
    run_id        BIGINT       NOT NULL DEFAULT 0,
    seen_at       DATETIME2(3) NOT NULL DEFAULT NOW_UTC(),
    joined_at     DATETIME2(3) NOT NULL DEFAULT NOW_UTC(),
    ordering_seq  BIGINT       NOT NULL,
    dispatched_at DATETIME2(3) NOT NULL DEFAULT '2000-01-01 00:00:00',
    working       SMALLINT     NOT NULL DEFAULT 1,
    draining      SMALLINT     NOT NULL DEFAULT 0,
    rtt_us        BIGINT       NOT NULL DEFAULT 0,
    PRIMARY KEY (engine_id)
);

-- DRIVER: sqlite
CREATE TABLE IF NOT EXISTS dwarf_peers (
    engine_id     INTEGER  NOT NULL PRIMARY KEY,
    run_id        INTEGER  NOT NULL DEFAULT 0,
    seen_at       DATETIME NOT NULL DEFAULT NOW_UTC(),
    joined_at     DATETIME NOT NULL DEFAULT NOW_UTC(),
    ordering_seq  INTEGER  NOT NULL,
    dispatched_at DATETIME NOT NULL DEFAULT '2000-01-01 00:00:00',
    working       INTEGER  NOT NULL DEFAULT 1,
    draining      INTEGER  NOT NULL DEFAULT 0,
    rtt_us        INTEGER  NOT NULL DEFAULT 0
);
