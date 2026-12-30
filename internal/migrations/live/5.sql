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
CREATE TABLE IF NOT EXISTS dwarf_early_resumes (
    early_resume_id   BIGINT       NOT NULL AUTO_INCREMENT,
    flow_id           BIGINT       NOT NULL,
    interrupt_name    VARCHAR(512) NOT NULL,
    resume_data       LONGTEXT     NOT NULL,
    resume_data_bytes INT          NOT NULL,
    created_at        DATETIME(3)  NOT NULL DEFAULT NOW_UTC(),
    PRIMARY KEY (early_resume_id),
    UNIQUE INDEX idx_dwarf_early_resumes_name (flow_id, interrupt_name)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;

-- DRIVER: pgx
CREATE TABLE IF NOT EXISTS dwarf_early_resumes (
    early_resume_id   BIGSERIAL    NOT NULL,
    flow_id           BIGINT       NOT NULL,
    interrupt_name    VARCHAR(512) COLLATE "C" NOT NULL,
    resume_data       TEXT         NOT NULL,
    resume_data_bytes INT          NOT NULL,
    created_at        TIMESTAMP(3) NOT NULL DEFAULT NOW_UTC(),
    PRIMARY KEY (early_resume_id)
);

-- DRIVER: pgx
CREATE UNIQUE INDEX IF NOT EXISTS idx_dwarf_early_resumes_name ON dwarf_early_resumes (flow_id, interrupt_name);

-- DRIVER: mssql
CREATE TABLE dwarf_early_resumes (
    early_resume_id   BIGINT         NOT NULL IDENTITY(1,1),
    flow_id           BIGINT         NOT NULL,
    interrupt_name    NVARCHAR(512) COLLATE Latin1_General_100_BIN2 NOT NULL,
    resume_data       VARBINARY(MAX) NOT NULL,
    resume_data_bytes INT            NOT NULL,
    created_at        DATETIME2(3)   NOT NULL DEFAULT NOW_UTC(),
    PRIMARY KEY (early_resume_id)
);

-- DRIVER: mssql
CREATE UNIQUE INDEX idx_dwarf_early_resumes_name ON dwarf_early_resumes (flow_id, interrupt_name);

-- DRIVER: sqlite
CREATE TABLE IF NOT EXISTS dwarf_early_resumes (
    early_resume_id   INTEGER  NOT NULL PRIMARY KEY AUTOINCREMENT,
    flow_id           INTEGER  NOT NULL,
    interrupt_name    TEXT     NOT NULL,
    resume_data       TEXT     NOT NULL,
    resume_data_bytes INTEGER  NOT NULL,
    created_at        DATETIME NOT NULL DEFAULT NOW_UTC()
);

-- DRIVER: sqlite
CREATE UNIQUE INDEX IF NOT EXISTS idx_dwarf_early_resumes_name ON dwarf_early_resumes (flow_id, interrupt_name);
