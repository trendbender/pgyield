-- pgyield schema. Idempotent: run it again on upgrade (`pgyield init`).
--
-- Three tables and two functions:
--   job_kind   what can run: class, command, limits. Edited by people, not by code.
--   job_queue  the jobs themselves, their progress and checkpoint.
--   job_event  what happened to each job; rows with notify = true go to the notify hook.
--   enqueue()  put a job in the queue; returns minus the id of an identical active job instead of a duplicate.
--   action()   stop | resume | retry | up — the same rules for the CLI, an admin page or your own code.

CREATE SCHEMA IF NOT EXISTS pgyield;

CREATE TABLE IF NOT EXISTS pgyield.job_kind (
    kind       text PRIMARY KEY,
    class      text NOT NULL CHECK (class IN ('deploy', 'heavy', 'light')),
    command    text[] NOT NULL CHECK (cardinality(command) > 0),  -- argv, no shell; job args arrive in PGYIELD_ARGS
    resumable  boolean NOT NULL DEFAULT false,   -- stops at a checkpoint on request (exit 75) and continues from it
    limit_min  integer CHECK (limit_min > 0),    -- one attempt longer than this: alert; resumable jobs are stopped
    stall_min  integer CHECK (stall_min > 0),    -- progress unchanged this long: "stalled" alert
    yield_min  integer CHECK (yield_min > 0),    -- after this many minutes, give the slot to another waiting heavy job
    about      text NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS pgyield.job_queue (
    id               bigserial PRIMARY KEY,
    kind             text NOT NULL REFERENCES pgyield.job_kind (kind),
    class            text NOT NULL CHECK (class IN ('deploy', 'heavy', 'light')),
    title            text NOT NULL,
    args             jsonb NOT NULL DEFAULT '{}'::jsonb,
    status           text NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued', 'running', 'pausing', 'paused', 'stopped', 'done', 'error')),
    priority         integer NOT NULL DEFAULT 0,      -- higher goes first; waiting jobs also age (see dispatcher)
    resumable        boolean NOT NULL DEFAULT false,
    stop_requested   text CHECK (stop_requested IN ('deploy', 'user', 'limit', 'yield')),
    hold_reason      text,                            -- why it waits, in words; written by the dispatcher
    after_job        bigint REFERENCES pgyield.job_queue (id) ON DELETE SET NULL,   -- start only after this job is done
    not_before       timestamptz,                     -- the job exited 75 by itself: retry no earlier than this
    done             bigint,
    total            bigint,
    note             text,                            -- what the job is doing now, in words
    state            jsonb NOT NULL DEFAULT '{}'::jsonb,   -- checkpoint: everything needed to continue
    limit_min        integer,
    stall_min        integer,
    yield_min        integer,
    created_by       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    waiting_since    timestamptz,                     -- set by trigger when the job enters queued or paused
    started_at       timestamptz,                     -- start of the current attempt
    first_started_at timestamptz,
    finished_at      timestamptz,
    heartbeat        timestamptz,                     -- the runner writes it every 30 s
    progress_at      timestamptz,                     -- last time done or note changed
    attempts         integer NOT NULL DEFAULT 0,      -- also the lease token of the current runner
    start_priority   integer,                         -- effective priority at the moment the job got its slot
    rc               integer,
    error            text,
    log_path         text,
    alerts           jsonb NOT NULL DEFAULT '{}'::jsonb    -- watchdog: when each alert was last sent
);

CREATE INDEX IF NOT EXISTS job_queue_active_idx ON pgyield.job_queue (status, priority DESC, id)
    WHERE status IN ('queued', 'running', 'pausing', 'paused');
CREATE INDEX IF NOT EXISTS job_queue_dedup_idx ON pgyield.job_queue (kind)
    WHERE status IN ('queued', 'running', 'pausing', 'paused');

CREATE TABLE IF NOT EXISTS pgyield.job_event (
    id       bigserial PRIMARY KEY,
    job_id   bigint NOT NULL REFERENCES pgyield.job_queue (id) ON DELETE CASCADE,
    at       timestamptz NOT NULL DEFAULT now(),
    kind     text NOT NULL,                  -- queued start end error pause stall limit action info
    text     text NOT NULL,
    notify   boolean NOT NULL DEFAULT false,
    sent_at  timestamptz
);
CREATE INDEX IF NOT EXISTS job_event_job_idx ON pgyield.job_event (job_id, id);
CREATE INDEX IF NOT EXISTS job_event_unsent_idx ON pgyield.job_event (id) WHERE notify AND sent_at IS NULL;

CREATE TABLE IF NOT EXISTS pgyield.setting (
    key         text PRIMARY KEY,                -- 'hold' (maintenance window), 'dispatcher' (its last tick)
    value       jsonb NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- waiting_since: aging counts from the moment the job started to wait (queued or paused), not from creation.
CREATE OR REPLACE FUNCTION pgyield.tg_waiting_since() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status IN ('queued', 'paused')
       AND (TG_OP = 'INSERT' OR OLD.status NOT IN ('queued', 'paused') OR NEW.waiting_since IS NULL) THEN
        NEW.waiting_since := now();
    END IF;
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS job_queue_waiting_since ON pgyield.job_queue;
CREATE TRIGGER job_queue_waiting_since BEFORE INSERT OR UPDATE OF status ON pgyield.job_queue
    FOR EACH ROW EXECUTE FUNCTION pgyield.tg_waiting_since();

-- Enqueue. An identical job (same kind and args) that is still active is not queued twice:
-- the function returns minus its id. The advisory lock makes two concurrent calls see each other.
CREATE OR REPLACE FUNCTION pgyield.enqueue(p_kind text, p_title text, p_args jsonb DEFAULT '{}'::jsonb,
                                           p_priority integer DEFAULT 0, p_by text DEFAULT NULL,
                                           p_after bigint DEFAULT NULL)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE k pgyield.job_kind; jid bigint;
BEGIN
    SELECT * INTO k FROM pgyield.job_kind WHERE kind = p_kind;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'pgyield: unknown job kind "%"', p_kind;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext('pgyield.enqueue:' || p_kind));
    SELECT id INTO jid FROM pgyield.job_queue
     WHERE kind = p_kind AND args = coalesce(p_args, '{}'::jsonb)
       AND status IN ('queued', 'running', 'pausing', 'paused')
     ORDER BY id LIMIT 1;
    IF FOUND THEN
        INSERT INTO pgyield.job_event (job_id, kind, text)
        VALUES (jid, 'action', 'duplicate not queued (by ' || coalesce(p_by, '?') || ')');
        RETURN -jid;
    END IF;
    INSERT INTO pgyield.job_queue (kind, class, title, args, priority, resumable, limit_min, stall_min, yield_min,
                                   created_by, after_job)
    VALUES (p_kind, k.class, p_title, coalesce(p_args, '{}'::jsonb), coalesce(p_priority, 0), k.resumable,
            k.limit_min, k.stall_min, k.yield_min, p_by, p_after)
    RETURNING id INTO jid;
    INSERT INTO pgyield.job_event (job_id, kind, text) VALUES (jid, 'queued', 'queued by ' || coalesce(p_by, '?'));
    RETURN jid;
END $$;

-- Actions. One function, so every front end (CLI, admin page, chat bot) follows the same rules.
CREATE OR REPLACE FUNCTION pgyield.action(p_id bigint, p_action text, p_by text DEFAULT NULL)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE j pgyield.job_queue; msg text;
BEGIN
    SELECT * INTO j FROM pgyield.job_queue WHERE id = p_id FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'pgyield: job #% not found', p_id;
    END IF;
    IF p_action = 'stop' THEN
        IF j.status IN ('queued', 'paused') THEN
            UPDATE pgyield.job_queue SET status = 'stopped', stop_requested = NULL, hold_reason = NULL WHERE id = p_id;
            msg := 'stopped; will not start until resumed';
        ELSIF j.status IN ('running', 'pausing') AND j.resumable THEN
            UPDATE pgyield.job_queue SET status = 'pausing', stop_requested = 'user' WHERE id = p_id;
            msg := 'will stop at the next checkpoint';
        ELSIF j.status = 'running' THEN
            RAISE EXCEPTION 'pgyield: job #% is not resumable and cannot stop at a checkpoint; wait for it to finish', p_id;
        ELSE
            RAISE EXCEPTION 'pgyield: job #% is not active (status %)', p_id, j.status;
        END IF;
    ELSIF p_action = 'resume' THEN
        IF j.status = 'pausing' AND j.stop_requested = 'user' THEN
            UPDATE pgyield.job_queue SET status = 'running', stop_requested = NULL WHERE id = p_id;
            msg := 'stop request withdrawn';
        ELSIF j.status IN ('stopped', 'paused') OR (j.status = 'error' AND j.resumable) THEN
            UPDATE pgyield.job_queue SET status = 'queued', stop_requested = NULL, error = NULL, finished_at = NULL,
                                         not_before = NULL
             WHERE id = p_id;
            msg := 'queued; continues from its checkpoint';
        ELSE
            RAISE EXCEPTION 'pgyield: resume works on stopped, paused or failed resumable jobs (job #% is %)', p_id, j.status;
        END IF;
    ELSIF p_action = 'retry' THEN
        IF j.status NOT IN ('error', 'stopped', 'done') THEN
            RAISE EXCEPTION 'pgyield: retry works on failed, stopped or finished jobs (job #% is %)', p_id, j.status;
        END IF;
        UPDATE pgyield.job_queue SET status = 'queued', stop_requested = NULL, error = NULL, rc = NULL,
                                     finished_at = NULL, not_before = NULL, state = '{}'::jsonb, done = NULL,
                                     total = NULL, note = NULL, alerts = '{}'::jsonb
         WHERE id = p_id;
        msg := 'queued again from the start';
    ELSIF p_action = 'up' THEN
        IF j.status NOT IN ('queued', 'paused', 'stopped') THEN
            RAISE EXCEPTION 'pgyield: only a waiting job can be moved up (job #% is %)', p_id, j.status;
        END IF;
        UPDATE pgyield.job_queue
           SET priority = (SELECT coalesce(max(priority), 0) + 1 FROM pgyield.job_queue
                            WHERE class = j.class AND status IN ('queued', 'running', 'pausing', 'paused'))
         WHERE id = p_id;
        msg := 'moved to the top of its class';
    ELSE
        RAISE EXCEPTION 'pgyield: action must be stop | resume | retry | up, got "%"', p_action;
    END IF;
    INSERT INTO pgyield.job_event (job_id, kind, text)
    VALUES (p_id, 'action', p_action || ' by ' || coalesce(p_by, '?') || ': ' || msg);
    RETURN msg;
END $$;
