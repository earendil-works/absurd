-- Migration from 0.5.1 to main
-- Fence worker writes by claim token and bound cleanup by task creation time.
-- Existing claims keep a NULL token and finish using the legacy signatures.

do $$
declare
  v_queue text;
begin
  for v_queue in select queue_name from absurd.queues order by queue_name
  loop
    execute format(
      'alter table absurd.%I add column if not exists claim_token uuid',
      'r_' || v_queue
    );
  end loop;
end;
$$;

create or replace function absurd.get_schema_version ()
  returns text
  language sql
as $$
  select 'main'::text;
$$;

create or replace function absurd.ensure_queue_tables (p_queue_name text)
  returns void
  language plpgsql
as $$
declare
  v_storage_mode text := 'unpartitioned';
  v_t_suffix text;
  v_r_suffix text;
  v_c_suffix text;
  v_w_suffix text;
  v_t_idempotency_def text;
begin
  perform absurd.validate_queue_name(p_queue_name);

  select storage_mode into v_storage_mode
  from absurd.queues
  where queue_name = p_queue_name;

  v_storage_mode := coalesce(v_storage_mode, 'unpartitioned');

  if v_storage_mode not in ('unpartitioned', 'partitioned') then
    raise exception 'Unsupported queue storage mode "%"', v_storage_mode;
  end if;

  if v_storage_mode = 'partitioned' then
    v_t_suffix := 'partition by range (task_id)';
    v_r_suffix := 'partition by range (run_id)';
    v_c_suffix := 'partition by range (task_id)';
    v_w_suffix := 'partition by range (run_id)';
    v_t_idempotency_def := 'idempotency_key text';
  else
    v_t_suffix := 'with (fillfactor=70)';
    v_r_suffix := 'with (fillfactor=70)';
    v_c_suffix := 'with (fillfactor=70)';
    v_w_suffix := '';
    v_t_idempotency_def := 'idempotency_key text unique';
  end if;

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid primary key,
        task_name text not null,
        params jsonb not null,
        headers jsonb,
        retry_strategy jsonb,
        max_attempts integer,
        cancellation jsonb,
        enqueue_at timestamptz not null default absurd.current_time(),
        first_started_at timestamptz,
        state text not null check (state in (''pending'', ''running'', ''sleeping'', ''completed'', ''failed'', ''cancelled'')),
        attempts integer not null default 0,
        last_attempt_run uuid,
        completed_payload jsonb,
        cancelled_at timestamptz,
        %s
     ) %s',
    't_' || p_queue_name,
    v_t_idempotency_def,
    v_t_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        run_id uuid primary key,
        task_id uuid not null,
        attempt integer not null,
        state text not null check (state in (''pending'', ''running'', ''sleeping'', ''completed'', ''failed'', ''cancelled'')),
        claimed_by text,
        claim_expires_at timestamptz,
        available_at timestamptz not null,
        wake_event text,
        event_payload jsonb,
        started_at timestamptz,
        completed_at timestamptz,
        failed_at timestamptz,
        result jsonb,
        failure_reason jsonb,
        created_at timestamptz not null default absurd.current_time(),
        claim_token uuid
     ) %s',
    'r_' || p_queue_name,
    v_r_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid not null,
        checkpoint_name text not null,
        state jsonb,
        status text not null default ''committed'',
        owner_run_id uuid,
        updated_at timestamptz not null default absurd.current_time(),
        primary key (task_id, checkpoint_name)
     ) %s',
    'c_' || p_queue_name,
    v_c_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        event_name text primary key,
        payload jsonb,
        emitted_at timestamptz not null default absurd.current_time()
     )',
    'e_' || p_queue_name
  );

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid not null,
        run_id uuid not null,
        step_name text not null,
        event_name text not null,
        timeout_at timestamptz,
        created_at timestamptz not null default absurd.current_time(),
        primary key (run_id, step_name)
     ) %s',
    'w_' || p_queue_name,
    v_w_suffix
  );

  if v_storage_mode = 'partitioned' then
    execute format(
      'create table if not exists absurd.%I (
          idempotency_key text primary key,
          task_id uuid not null
       )',
      'i_' || p_queue_name
    );
  end if;

  execute format(
    'create index if not exists %I on absurd.%I (state, available_at)',
    ('r_' || p_queue_name) || '_sai',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)',
    ('r_' || p_queue_name) || '_ti',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (claim_expires_at)
      where state = ''running''
        and claim_expires_at is not null',
    ('r_' || p_queue_name) || '_cei',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)
      where cancellation is not null',
    ('t_' || p_queue_name) || '_ci',
    't_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (event_name)',
    ('w_' || p_queue_name) || '_eni',
    'w_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)',
    ('w_' || p_queue_name) || '_ti',
    'w_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (emitted_at)',
    ('e_' || p_queue_name) || '_eai',
    'e_' || p_queue_name
  );

  if v_storage_mode = 'partitioned' then
    execute format(
      'create index if not exists %I on absurd.%I (task_id)',
      ('i_' || p_queue_name) || '_ti',
      'i_' || p_queue_name
    );

    perform absurd.ensure_partitions(p_queue_name);
  end if;
end;
$$;

create or replace function absurd._claim_task (
  p_queue_name text,
  p_worker_id text,
  p_claim_timeout integer,
  p_qty integer,
  p_fenced boolean
)
  returns table (
    run_id uuid,
    task_id uuid,
    attempt integer,
    task_name text,
    params jsonb,
    retry_strategy jsonb,
    max_attempts integer,
    headers jsonb,
    wake_event text,
    event_payload jsonb,
    claim_token uuid
  )
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_claim_timeout integer := greatest(coalesce(p_claim_timeout, 30), 0);
  v_worker_id text := coalesce(nullif(p_worker_id, ''), 'worker');
  v_qty integer := greatest(coalesce(p_qty, 1), 1);
  v_claim_until timestamptz := null;
  v_sql text;
  v_expired_run record;
  v_cancel_candidate record;
  v_expired_sweep_limit integer;
begin
  if v_claim_timeout > 0 then
    v_claim_until := v_now + make_interval(secs => v_claim_timeout);
  end if;

  -- Keep claim polling work bounded: process at most v_qty expired leases
  -- per claim call.
  v_expired_sweep_limit := greatest(v_qty, 1);

  -- Apply cancellation rules before claiming.
  --
  -- Use cancel_task() so lock order stays consistent (runs first, task second)
  -- with complete_run()/fail_run().
  for v_cancel_candidate in
    execute format(
      'select task_id
         from absurd.%I
        where state in (''pending'', ''sleeping'', ''running'')
          and cancellation is not null
          and (
            (
              (cancellation->>''max_delay'')::bigint is not null
              and first_started_at is null
              and extract(epoch from ($1 - enqueue_at)) >= (cancellation->>''max_delay'')::bigint
            )
            or
            (
              (cancellation->>''max_duration'')::bigint is not null
              and first_started_at is not null
              and extract(epoch from ($1 - first_started_at)) >= (cancellation->>''max_duration'')::bigint
            )
          )
        order by task_id',
      't_' || p_queue_name
    )
  using v_now
  loop
    perform absurd.cancel_task(p_queue_name, v_cancel_candidate.task_id);
  end loop;

  for v_expired_run in
    execute format(
      'select run_id,
              claimed_by,
              claim_token,
              claim_expires_at,
              attempt
         from absurd.%I
        where state = ''running''
          and claim_expires_at is not null
          and claim_expires_at <= $1
        order by claim_expires_at, run_id
        limit $2
        for update skip locked',
      'r_' || p_queue_name
    )
  using v_now, v_expired_sweep_limit
  loop
    perform absurd.fail_run(
      p_queue_name,
      v_expired_run.run_id,
      jsonb_strip_nulls(jsonb_build_object(
        'name', '$ClaimTimeout',
        'message', 'worker did not finish task within claim interval',
        'workerId', v_expired_run.claimed_by,
        'claimExpiredAt', v_expired_run.claim_expires_at,
        'attempt', v_expired_run.attempt
      )),
      null,
      v_expired_run.claim_token
    );
  end loop;

  v_sql := format(
    'with candidate as (
        select r.run_id
          from absurd.%1$I r
          join absurd.%2$I t on t.task_id = r.task_id
         where r.state in (''pending'', ''sleeping'')
           and t.state in (''pending'', ''sleeping'', ''running'')
           and r.available_at <= $1
         order by r.available_at, r.run_id
         limit $2
         for update skip locked
     ),
     updated as (
        update absurd.%1$I r
           set state = ''running'',
               claimed_by = $3,
               claim_token = case when $5 then gen_random_uuid() end,
               claim_expires_at = $4,
               started_at = $1,
               available_at = $1
         where run_id in (select run_id from candidate)
         returning r.run_id, r.task_id, r.attempt, r.claim_token
     ),
     task_upd as (
        update absurd.%2$I t
           set state = ''running'',
               attempts = greatest(t.attempts, u.attempt),
               first_started_at = coalesce(t.first_started_at, $1),
               last_attempt_run = u.run_id
          from updated u
         where t.task_id = u.task_id
         returning t.task_id
     ),
     wait_cleanup as (
        delete from absurd.%3$I w
         using updated u
        where w.run_id = u.run_id
          and w.timeout_at is not null
          and w.timeout_at <= $1
        returning w.run_id
     )
     select
       u.run_id,
       u.task_id,
       u.attempt,
       t.task_name,
       t.params,
       t.retry_strategy,
       t.max_attempts,
       t.headers,
       r.wake_event,
       r.event_payload,
       u.claim_token
     from updated u
     join absurd.%1$I r on r.run_id = u.run_id
     join absurd.%2$I t on t.task_id = u.task_id
     order by r.available_at, u.run_id',
    'r_' || p_queue_name,
    't_' || p_queue_name,
    'w_' || p_queue_name
  );

  return query execute v_sql using v_now, v_qty, v_worker_id, v_claim_until, p_fenced;
end;
$$;

create or replace function absurd.claim_task (
  p_queue_name text,
  p_worker_id text,
  p_claim_timeout integer default 30,
  p_qty integer default 1
)
  returns table (
    run_id uuid,
    task_id uuid,
    attempt integer,
    task_name text,
    params jsonb,
    retry_strategy jsonb,
    max_attempts integer,
    headers jsonb,
    wake_event text,
    event_payload jsonb
  )
  language sql
as $$
  select run_id, task_id, attempt, task_name, params, retry_strategy,
         max_attempts, headers, wake_event, event_payload
    from absurd._claim_task($1, $2, $3, $4, false);
$$;

create or replace function absurd.claim_task_with_token (
  p_queue_name text,
  p_worker_id text,
  p_claim_timeout integer default 30,
  p_qty integer default 1
)
  returns table (
    run_id uuid,
    task_id uuid,
    attempt integer,
    task_name text,
    params jsonb,
    retry_strategy jsonb,
    max_attempts integer,
    headers jsonb,
    wake_event text,
    event_payload jsonb,
    claim_token uuid
  )
  language sql
as $$
  select * from absurd._claim_task($1, $2, $3, $4, true);
$$;

create or replace function absurd._check_claim (p_actual uuid, p_expected uuid)
  returns void
  language plpgsql
as $$
begin
  if p_actual is distinct from p_expected then
    raise exception sqlstate 'AB004' using message = 'The worker claim has been lost';
  end if;
end;
$$;

create or replace function absurd.complete_run (
  p_queue_name text,
  p_run_id uuid,
  p_state jsonb,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
  v_state text;
  v_now timestamptz := absurd.current_time();
begin
  execute format(
    'select task_id, state, claim_token
       from absurd.%I
      where run_id = $1
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_state, v_claim_token
  using p_run_id;

  if v_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;
  if v_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" not found in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_state <> 'running' then
    raise exception 'Run "%" is not currently running in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'update absurd.%I
        set state = ''completed'',
            claim_token = null,
            completed_at = $2,
            result = $3
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, v_now, p_state;

  execute format(
    'update absurd.%I
        set state = ''completed'',
            completed_payload = $2,
            last_attempt_run = $3
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id, p_state, p_run_id;

  execute format(
    'delete from absurd.%I where run_id = $1',
    'w_' || p_queue_name
  ) using p_run_id;
end;
$$;

create or replace function absurd.complete_run (
  p_queue_name text,
  p_run_id uuid,
  p_state jsonb default null
)
  returns void
  language sql
as $$
  select absurd.complete_run($1, $2, $3, null::uuid);
$$;

create or replace function absurd.schedule_run (
  p_queue_name text,
  p_run_id uuid,
  p_wake_at timestamptz,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
begin
  execute format(
    'select task_id, claim_token
       from absurd.%I
      where run_id = $1
        and state = ''running''
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_claim_token
  using p_run_id;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" is not currently running in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'update absurd.%I
        set state = ''sleeping'',
            claimed_by = null,
            claim_token = null,
            claim_expires_at = null,
            available_at = $2,
            wake_event = null
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, p_wake_at;

  execute format(
    'update absurd.%I
        set state = ''sleeping''
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id;
end;
$$;

create or replace function absurd.schedule_run (
  p_queue_name text,
  p_run_id uuid,
  p_wake_at timestamptz
)
  returns void
  language sql
as $$
  select absurd.schedule_run($1, $2, $3, null::uuid);
$$;

create or replace function absurd.fail_run (
  p_queue_name text,
  p_run_id uuid,
  p_reason jsonb,
  p_retry_at timestamptz,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
  v_attempt integer;
  v_run_state text;
  v_retry_strategy jsonb;
  v_max_attempts integer;
  v_now timestamptz := absurd.current_time();
  v_next_attempt integer;
  v_delay_seconds double precision := 0;
  v_next_available timestamptz;
  v_first_started timestamptz;
  v_cancellation jsonb;
  v_max_duration bigint;
  v_task_cancel boolean := false;
  v_new_run_id uuid;
  v_task_state_after text;
  v_recorded_attempt integer;
  v_last_attempt_run uuid := p_run_id;
  v_cancelled_at timestamptz := null;
begin
  execute format(
    'select r.task_id, r.attempt, r.state, r.claim_token
       from absurd.%I r
      where r.run_id = $1
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_attempt, v_run_state, v_claim_token
  using p_run_id;

  if v_run_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" cannot be failed in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_run_state not in ('running', 'sleeping') then
    raise exception 'Run "%" cannot be failed in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'select retry_strategy, max_attempts, first_started_at, cancellation
       from absurd.%I
      where task_id = $1
      for update',
    't_' || p_queue_name
  )
  into v_retry_strategy, v_max_attempts, v_first_started, v_cancellation
  using v_task_id;

  execute format(
    'update absurd.%I
        set state = ''failed'',
            claim_token = null,
            wake_event = null,
            failed_at = $2,
            failure_reason = $3
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, v_now, p_reason;

  v_next_attempt := v_attempt + 1;
  v_task_state_after := 'failed';
  v_recorded_attempt := v_attempt;

  if v_max_attempts is null or v_next_attempt <= v_max_attempts then
    if p_retry_at is not null then
      v_next_available := p_retry_at;
    else
      -- Legacy tasks may contain retry strategies that predate validation. If
      -- one is invalid, fail the task permanently rather than wedging the queue.
      begin
        v_delay_seconds := absurd.retry_delay_seconds(v_retry_strategy, v_attempt);
        v_next_available := v_now + (v_delay_seconds * interval '1 second');
      exception
        when sqlstate 'AB003' then
          v_next_available := null;
      end;
    end if;

    if v_next_available < v_now then
      v_next_available := v_now;
    end if;

    if v_cancellation is not null then
      v_max_duration := (v_cancellation->>'max_duration')::bigint;
      if v_max_duration is not null and v_first_started is not null then
        if extract(epoch from (v_next_available - v_first_started)) >= v_max_duration then
          v_task_cancel := true;
        end if;
      end if;
    end if;

    if not v_task_cancel and v_next_available is not null then
      v_task_state_after := case when v_next_available > v_now then 'sleeping' else 'pending' end;
      v_new_run_id := absurd.portable_uuidv7();
      v_recorded_attempt := v_next_attempt;
      v_last_attempt_run := v_new_run_id;
      execute format(
        'insert into absurd.%I (run_id, task_id, attempt, state, available_at, wake_event, event_payload, result, failure_reason)
         values ($1, $2, $3, $4, $5, null, null, null, null)',
        'r_' || p_queue_name
      )
      using v_new_run_id, v_task_id, v_next_attempt, v_task_state_after, v_next_available;
    end if;
  end if;

  if v_task_cancel then
    v_task_state_after := 'cancelled';
    v_cancelled_at := v_now;
    v_recorded_attempt := greatest(v_recorded_attempt, v_attempt);
    v_last_attempt_run := p_run_id;
  end if;

  execute format(
    'update absurd.%I
        set state = $2,
            attempts = greatest(attempts, $3),
            last_attempt_run = $4,
            cancelled_at = coalesce(cancelled_at, $5)
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id, v_task_state_after, v_recorded_attempt, v_last_attempt_run, v_cancelled_at;

  execute format(
    'delete from absurd.%I where run_id = $1',
    'w_' || p_queue_name
  ) using p_run_id;
end;
$$;

create or replace function absurd.fail_run (
  p_queue_name text,
  p_run_id uuid,
  p_reason jsonb,
  p_retry_at timestamptz default null
)
  returns void
  language sql
as $$
  select absurd.fail_run($1, $2, $3, $4, null::uuid);
$$;

create or replace function absurd.set_task_checkpoint_state (
  p_queue_name text,
  p_task_id uuid,
  p_step_name text,
  p_state jsonb,
  p_owner_run uuid,
  p_extend_claim_by integer,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_now timestamptz := absurd.current_time();
  v_new_attempt integer;
  v_existing_attempt integer;
  v_existing_owner uuid;
  v_task_state text;
  v_run_state text;
begin
  if p_step_name is null or length(trim(p_step_name)) = 0 then
    raise exception 'step_name must be provided';
  end if;

  -- A sweep may fail this run while the checkpoint is waiting. Lock and
  -- recheck it before extending the lease or writing any checkpoint.
  execute format(
    'select r.attempt, r.state, t.state, r.claim_token
       from absurd.%I r
       join absurd.%I t on t.task_id = r.task_id
      where r.run_id = $1 and r.task_id = $2
      for update of r',
    'r_' || p_queue_name,
    't_' || p_queue_name
  )
  into v_new_attempt, v_run_state, v_task_state, v_claim_token
  using p_owner_run, p_task_id;

  if v_run_state = 'cancelled' or v_task_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_owner_run, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_new_attempt is null then
    raise exception 'Run "%" not found for checkpoint', p_owner_run;
  end if;

  -- Extend the claim if requested
  if p_extend_claim_by is not null and p_extend_claim_by > 0 then
    execute format(
      'update absurd.%I
          set claim_expires_at = $2 + make_interval(secs => $3)
        where run_id = $1
          and state = ''running''
          and claim_expires_at is not null',
      'r_' || p_queue_name
    )
    using p_owner_run, v_now, p_extend_claim_by;
  end if;

  execute format(
    'select c.owner_run_id,
            r.attempt
       from absurd.%I c
       left join absurd.%I r on r.run_id = c.owner_run_id
      where c.task_id = $1
        and c.checkpoint_name = $2',
    'c_' || p_queue_name,
    'r_' || p_queue_name
  )
  into v_existing_owner, v_existing_attempt
  using p_task_id, p_step_name;

  if v_existing_owner is null or v_existing_attempt is null or v_new_attempt >= v_existing_attempt then
    execute format(
      'insert into absurd.%I (task_id, checkpoint_name, state, status, owner_run_id, updated_at)
       values ($1, $2, $3, ''committed'', $4, $5)
       on conflict (task_id, checkpoint_name)
       do update set state = excluded.state,
                     status = excluded.status,
                     owner_run_id = excluded.owner_run_id,
                     updated_at = excluded.updated_at',
      'c_' || p_queue_name
    ) using p_task_id, p_step_name, p_state, p_owner_run, v_now;
  end if;
end;
$$;

create or replace function absurd.set_task_checkpoint_state (
  p_queue_name text,
  p_task_id uuid,
  p_step_name text,
  p_state jsonb,
  p_owner_run uuid,
  p_extend_claim_by integer default null
)
  returns void
  language sql
as $$
  select absurd.set_task_checkpoint_state($1, $2, $3, $4, $5, $6, null::uuid);
$$;

create or replace function absurd.extend_claim (
  p_queue_name text,
  p_run_id uuid,
  p_extend_by integer,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_now timestamptz := absurd.current_time();
  v_task_state text;
  v_run_state text;
  v_claim_expires_at timestamptz;
begin
  if p_extend_by is null or p_extend_by <= 0 then
    raise exception 'extend_by must be > 0';
  end if;

  execute format(
    'select r.state,
            r.claim_expires_at,
            t.state, r.claim_token
       from absurd.%I r
       join absurd.%I t on t.task_id = r.task_id
      where r.run_id = $1
      for update',
    'r_' || p_queue_name,
    't_' || p_queue_name
  )
  into v_run_state, v_claim_expires_at, v_task_state, v_claim_token
  using p_run_id;

  if v_task_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_run_state is null then
    raise exception 'Run "%" not found in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_run_state <> 'running' then
    raise exception 'Run "%" is not currently running in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_claim_expires_at is null then
    raise exception 'Run "%" does not have an active claim in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'update absurd.%I
        set claim_expires_at = $2 + make_interval(secs => $3)
      where run_id = $1',
    'r_' || p_queue_name
  )
  using p_run_id, v_now, p_extend_by;
end;
$$;

create or replace function absurd.extend_claim (
  p_queue_name text,
  p_run_id uuid,
  p_extend_by integer
)
  returns void
  language sql
as $$
  select absurd.extend_claim($1, $2, $3, null::uuid);
$$;

create or replace function absurd.await_event (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer,
  p_claim_token uuid
)
  returns table (
    should_suspend boolean,
    payload jsonb
  )
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_run_state text;
  v_existing_payload jsonb;
  v_event_payload jsonb;
  v_checkpoint_payload jsonb;
  v_resolved_payload jsonb;
  v_timeout_at timestamptz;
  v_available_at timestamptz;
  v_now timestamptz := absurd.current_time();
  v_task_state text;
  v_wake_event text;
begin
  if p_event_name is null or length(trim(p_event_name)) = 0 then
    raise exception 'event_name must be provided';
  end if;

  if p_timeout is not null then
    if p_timeout < 0 then
      raise exception 'timeout must be non-negative';
    end if;
    v_timeout_at := v_now + (p_timeout::double precision * interval '1 second');
  end if;

  v_available_at := coalesce(v_timeout_at, 'infinity'::timestamptz);

  execute format(
    'select state
       from absurd.%I
      where task_id = $1
        and checkpoint_name = $2',
    'c_' || p_queue_name
  )
  into v_checkpoint_payload
  using p_task_id, p_step_name;

  if v_checkpoint_payload is not null then
    return query select false, v_checkpoint_payload;
    return;
  end if;

  -- Ensure a row exists for this event so we can take a row-level lock.
  --
  -- We use payload IS NULL as the sentinel for "not emitted yet".  emit_event
  -- always writes a non-NULL payload (at minimum JSON null).
  --
  -- Lock ordering is important to avoid deadlocks: await_event locks the event
  -- row first (FOR SHARE) and then the run row (FOR UPDATE).  emit_event
  -- naturally locks the event row via its UPSERT before touching waits/runs.
  execute format(
    'insert into absurd.%I (event_name, payload, emitted_at)
     values ($1, null, ''epoch''::timestamptz)
     on conflict (event_name) do nothing',
    'e_' || p_queue_name
  ) using p_event_name;

  execute format(
    'select 1
       from absurd.%I
      where event_name = $1
      for share',
    'e_' || p_queue_name
  ) using p_event_name;

  execute format(
    'select r.state, r.event_payload, r.wake_event, t.state, r.claim_token
       from absurd.%I r
       join absurd.%I t on t.task_id = r.task_id
      where r.run_id = $1 and r.task_id = $2
      for update',
    'r_' || p_queue_name,
    't_' || p_queue_name
  )
  into v_run_state, v_existing_payload, v_wake_event, v_task_state, v_claim_token
  using p_run_id, p_task_id;

  if v_task_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_run_state is null then
    raise exception 'Run "%" not found while awaiting event', p_run_id;
  end if;

  execute format(
    'select payload
       from absurd.%I
      where event_name = $1',
    'e_' || p_queue_name
  )
  into v_event_payload
  using p_event_name;

  if v_existing_payload is not null then
    execute format(
      'update absurd.%I
          set event_payload = null
        where run_id = $1',
      'r_' || p_queue_name
    ) using p_run_id;

    if v_event_payload is not null and v_event_payload = v_existing_payload then
      v_resolved_payload := v_existing_payload;
    end if;
  end if;

  if v_run_state <> 'running' then
    raise exception 'Run "%" must be running to await events', p_run_id;
  end if;

  if v_resolved_payload is null and v_event_payload is not null then
    v_resolved_payload := v_event_payload;
  end if;

  if v_resolved_payload is not null then
    execute format(
      'insert into absurd.%I (task_id, checkpoint_name, state, status, owner_run_id, updated_at)
       values ($1, $2, $3, ''committed'', $4, $5)
       on conflict (task_id, checkpoint_name)
       do update set state = excluded.state,
                     status = excluded.status,
                     owner_run_id = excluded.owner_run_id,
                     updated_at = excluded.updated_at',
      'c_' || p_queue_name
    ) using p_task_id, p_step_name, v_resolved_payload, p_run_id, v_now;
    return query select false, v_resolved_payload;
    return;
  end if;

  -- Detect if we resumed due to timeout: wake_event matches and payload is null
  if v_resolved_payload is null and v_wake_event = p_event_name and v_existing_payload is null then
    -- Resumed due to timeout; don't re-sleep and don't create a new wait
    execute format(
      'update absurd.%I set wake_event = null where run_id = $1',
      'r_' || p_queue_name
    ) using p_run_id;
    return query select false, null::jsonb;
    return;
  end if;

  execute format(
    'insert into absurd.%I (task_id, run_id, step_name, event_name, timeout_at, created_at)
     values ($1, $2, $3, $4, $5, $6)
     on conflict (run_id, step_name)
     do update set event_name = excluded.event_name,
                   timeout_at = excluded.timeout_at,
                   created_at = excluded.created_at',
    'w_' || p_queue_name
  ) using p_task_id, p_run_id, p_step_name, p_event_name, v_timeout_at, v_now;

  execute format(
    'update absurd.%I
        set state = ''sleeping'',
            claimed_by = null,
            claim_token = null,
            claim_expires_at = null,
            available_at = $3,
            wake_event = $2,
            event_payload = null
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, p_event_name, v_available_at;

  execute format(
    'update absurd.%I
        set state = ''sleeping''
      where task_id = $1',
    't_' || p_queue_name
  ) using p_task_id;

  return query select true, null::jsonb;
  return;
end;
$$;

create or replace function absurd.await_event (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer default null
)
  returns table (
    should_suspend boolean,
    payload jsonb
  )
  language sql
as $$
  select * from absurd.await_event($1, $2, $3, $4, $5, $6, null::uuid);
$$;

create or replace function absurd.cancel_task (
  p_queue_name text,
  p_task_id uuid
)
  returns void
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_task_state text;
begin
  -- Lock active runs before the task row so cancel_task() uses the same
  -- lock acquisition order as complete_run()/fail_run().
  execute format(
    'select run_id
       from absurd.%I
      where task_id = $1
        and state not in (''completed'', ''failed'', ''cancelled'')
      order by run_id
      for update',
    'r_' || p_queue_name
  ) using p_task_id;

  execute format(
    'select state
       from absurd.%I
      where task_id = $1
      for update',
    't_' || p_queue_name
  )
  into v_task_state
  using p_task_id;

  if v_task_state is null then
    raise exception 'Task "%" not found in queue "%"', p_task_id, p_queue_name;
  end if;

  if v_task_state in ('completed', 'failed', 'cancelled') then
    return;
  end if;

  execute format(
    'update absurd.%I
        set state = ''cancelled'',
            cancelled_at = coalesce(cancelled_at, $2)
      where task_id = $1',
    't_' || p_queue_name
  ) using p_task_id, v_now;

  execute format(
    'update absurd.%I
        set state = ''cancelled'',
            claimed_by = null,
            claim_token = null,
            claim_expires_at = null
      where task_id = $1
        and state not in (''completed'', ''failed'', ''cancelled'')',
    'r_' || p_queue_name
  ) using p_task_id;

  execute format(
    'delete from absurd.%I where task_id = $1',
    'w_' || p_queue_name
  ) using p_task_id;
end;
$$;

create or replace function absurd.cleanup_tasks (
  p_queue_name text,
  p_ttl_seconds integer,
  p_limit integer default 1000
)
  returns integer
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_cutoff timestamptz;
  v_deleted_count integer;
  v_task_id_bound uuid;
  v_storage_mode text;
  v_delete_idempotency text := '';
begin
  if p_ttl_seconds is null or p_ttl_seconds < 0 then
    raise exception 'TTL must be a non-negative number of seconds';
  end if;

  v_cutoff := v_now - (p_ttl_seconds * interval '1 second');
  if v_cutoff <= 'epoch'::timestamptz then
    return 0;
  end if;

  -- A task cannot finish before it was spawned. Bound the primary key scan
  -- by creation time, including the entire millisecond containing the cutoff.
  -- The terminal timestamp below is still authoritative for long-lived tasks.
  v_task_id_bound := absurd.uuidv7_floor(v_cutoff + interval '1 millisecond');

  select storage_mode into v_storage_mode
  from absurd.queues
  where queue_name = p_queue_name;

  -- Only partitioned queues store idempotency keys in a separate table.
  if v_storage_mode = 'partitioned' then
    v_delete_idempotency := format(
      'del_idempotency as (
         delete from absurd.%I where task_id in (select task_id from to_delete)
       ),',
      'i_' || p_queue_name
    );
  end if;

  execute format(
    'with to_delete as (
        select t.task_id
          from absurd.%1$I t
          left join absurd.%2$I r on r.run_id = t.last_attempt_run
         where t.task_id < $3
           and t.state in (''completed'', ''failed'', ''cancelled'')
           and case t.state
                 when ''completed'' then r.completed_at
                 when ''failed'' then r.failed_at
                 when ''cancelled'' then t.cancelled_at
               end < $1
         order by t.task_id
         limit $2
     ),
     del_waits as (
        delete from absurd.%3$I where task_id in (select task_id from to_delete)
     ),
     del_checkpoints as (
        delete from absurd.%4$I where task_id in (select task_id from to_delete)
     ),
     del_runs as (
        delete from absurd.%2$I where task_id in (select task_id from to_delete)
     ),
     %5$s
     del_tasks as (
        delete from absurd.%1$I where task_id in (select task_id from to_delete)
        returning 1
     )
     select count(*) from del_tasks',
    't_' || p_queue_name,
    'r_' || p_queue_name,
    'w_' || p_queue_name,
    'c_' || p_queue_name,
    v_delete_idempotency
  )
  into v_deleted_count
  using v_cutoff, p_limit, v_task_id_bound;

  return v_deleted_count;
end;
$$;

create or replace function absurd.portable_uuidv7 ()
  returns uuid
  language plpgsql
  volatile
as $$
declare
  ts_ms bigint;
  b bytea;
  rnd bytea;
  i int;
begin
  -- Native uuidv7() uses wall time, even when the session clock is overridden.
  if to_regprocedure('pg_catalog.uuidv7()') is not null
     and nullif(trim(current_setting('absurd.fake_now', true)), '') is null then
    return pg_catalog.uuidv7 ();
  end if;
  ts_ms := floor(extract(epoch from absurd.current_time()) * 1000)::bigint;
  rnd := uuid_send(pg_catalog.gen_random_uuid ());
  b := repeat(E'\\000', 16)::bytea;
  for i in 0..5 loop
    b := set_byte(b, i, ((ts_ms >> ((5 - i) * 8)) & 255)::int);
  end loop;
  for i in 6..15 loop
    b := set_byte(b, i, get_byte(rnd, i));
  end loop;
  b := set_byte(b, 6, ((get_byte(b, 6) & 15) | (7 << 4)));
  b := set_byte(b, 8, ((get_byte(b, 8) & 63) | 128));
  return encode(b, 'hex')::uuid;
end;
$$;


-- Durable event resolutions and explicit emission state.
-- This section is idempotent and may also be reapplied on development schemas
-- that already report "main". Historical timeout outcomes that older versions
-- did not record cannot be reconstructed; all pending waits are preserved.

do $$
declare
  v_queue text;
begin
  for v_queue in select queue_name from absurd.queues order by queue_name
  loop
    execute format(
      'alter table absurd.%I add column if not exists event_name text,
       add column if not exists timeout_at timestamptz',
      'c_' || v_queue
    );
    execute format(
      'alter table absurd.%I add column if not exists emitted boolean not null default false',
      'e_' || v_queue
    );
    execute format(
      'update absurd.%I set emitted = (payload is not null)',
      'e_' || v_queue
    );
    execute format(
      'with latest_waits as (
         select distinct on (task_id, step_name)
                task_id, step_name, run_id, event_name, timeout_at
           from absurd.%I w
          order by task_id, step_name, created_at desc, run_id desc
       )
       insert into absurd.%I (
         task_id, checkpoint_name, state, status, owner_run_id, updated_at,
         event_name, timeout_at
       )
       select w.task_id, w.step_name, null, ''event_pending'', w.run_id,
              absurd.current_time(), w.event_name, w.timeout_at
         from latest_waits w
       on conflict (task_id, checkpoint_name) do nothing',
      'w_' || v_queue,
      'c_' || v_queue
    );
    execute format(
      'with latest_waits as (
         select distinct on (task_id, step_name)
                task_id, step_name, run_id, event_name, timeout_at
           from absurd.%I w
          order by task_id, step_name, created_at desc, run_id desc
       )
       update absurd.%I c
          set status = ''event_pending'',
              state = null,
              event_name = w.event_name,
              timeout_at = w.timeout_at,
              owner_run_id = w.run_id,
              updated_at = absurd.current_time()
         from latest_waits w
        where c.task_id = w.task_id
          and c.checkpoint_name = w.step_name
          and c.state is null
          and c.status in (''committed'', ''pending'')',
      'w_' || v_queue,
      'c_' || v_queue
    );
    execute format(
      'create index if not exists %I on absurd.%I (event_name)
       where status = ''event_pending''',
      ('c_' || v_queue) || '_eni',
      'c_' || v_queue
    );
    execute format(
      'create index if not exists %I on absurd.%I (timeout_at)
       where status = ''event_pending'' and timeout_at is not null',
      ('c_' || v_queue) || '_eti',
      'c_' || v_queue
    );
  end loop;
end;
$$;

create or replace function absurd._resolve_event_wait (
  p_queue_name text,
  p_task_id uuid,
  p_step_name text,
  p_event_name text,
  p_resolution text,
  p_payload jsonb,
  p_now timestamptz
)
  returns text
  language plpgsql
as $$
declare
  v_status text;
  v_wait record;
  v_run_state text;
  v_woken boolean;
  v_row_count integer;
begin
  if p_resolution not in ('payload', 'timeout') then
    raise exception 'invalid event resolution "%"', p_resolution;
  end if;

  execute format(
    'select status
       from absurd.%I
      where task_id = $1
        and checkpoint_name = $2
      for update',
    'c_' || p_queue_name
  )
  into v_status
  using p_task_id, p_step_name;

  if v_status is null then
    return null;
  end if;
  if v_status <> 'event_pending' then
    return v_status;
  end if;

  execute format(
    'update absurd.%I
        set status = ''event_'' || $3,
            state = case when $3 = ''payload'' then $4 else null end,
            event_name = coalesce(event_name, $5),
            updated_at = $6
      where task_id = $1
        and checkpoint_name = $2
        and status = ''event_pending''',
    'c_' || p_queue_name
  ) using p_task_id, p_step_name, p_resolution, p_payload, p_event_name, p_now;

  -- A wait can have registrations from an earlier failed attempt and the
  -- current attempt. Lock them in a stable order before touching any run.
  for v_wait in
    execute format(
      'select run_id
         from absurd.%I
        where task_id = $1
          and step_name = $2
        order by run_id
        for update',
      'w_' || p_queue_name
    )
    using p_task_id, p_step_name
  loop
    execute format(
      'select state from absurd.%I where run_id = $1 for update',
      'r_' || p_queue_name
    )
    into v_run_state
    using v_wait.run_id;

    v_woken := false;
    if v_run_state = 'sleeping' then
      execute format(
        'update absurd.%I
            set state = ''pending'',
                available_at = $2,
                wake_event = case when $3 = ''timeout'' then $4 else null end,
                event_payload = case when $3 = ''payload'' then $5 else null end,
                claimed_by = null,
                claim_expires_at = null,
                claim_token = null
          where run_id = $1
            and state = ''sleeping''',
        'r_' || p_queue_name
      ) using v_wait.run_id, p_now, p_resolution, p_event_name, p_payload;
      get diagnostics v_row_count = row_count;
      v_woken := v_row_count > 0;
    end if;

    if v_woken then
      execute format(
        'update absurd.%I set state = ''pending'' where task_id = $1',
        't_' || p_queue_name
      ) using p_task_id;
    end if;
  end loop;

  execute format(
    'delete from absurd.%I where task_id = $1 and step_name = $2',
    'w_' || p_queue_name
  ) using p_task_id, p_step_name;

  return p_resolution;
end;
$$;

create or replace function absurd._resolve_expired_event_waits (
  p_queue_name text,
  p_now timestamptz,
  p_limit integer
)
  returns void
  language plpgsql
as $$
declare
  v_candidate record;
  v_emitted boolean;
  v_payload jsonb;
begin
  for v_candidate in
    execute format(
      'select task_id, checkpoint_name as step_name, event_name
         from absurd.%I
        where status = ''event_pending''
          and timeout_at is not null
          and timeout_at <= $1
        order by timeout_at, task_id, checkpoint_name
        limit $2',
      'c_' || p_queue_name
    )
    using p_now, greatest(coalesce(p_limit, 1), 1)
  loop
    execute format(
      'select emitted, payload
         from absurd.%I
        where event_name = $1
        for share',
      'e_' || p_queue_name
    )
    into v_emitted, v_payload
    using v_candidate.event_name;

    -- A missing row can only be an unemitted placeholder removed by an older
    -- cleanup version or manual SQL. Resolve the due wait instead of letting
    -- that candidate starve every later bounded sweep.
    if v_emitted is null then
      v_emitted := false;
      v_payload := null;
    end if;

    if v_emitted then
      perform absurd._resolve_event_wait(
        p_queue_name,
        v_candidate.task_id,
        v_candidate.step_name,
        v_candidate.event_name,
        'payload',
        v_payload,
        p_now
      );
    else
      perform absurd._resolve_event_wait(
        p_queue_name,
        v_candidate.task_id,
        v_candidate.step_name,
        v_candidate.event_name,
        'timeout',
        null,
        p_now
      );
    end if;
  end loop;
end;
$$;

create or replace function absurd.ensure_queue_tables (p_queue_name text)
  returns void
  language plpgsql
as $$
declare
  v_storage_mode text := 'unpartitioned';
  v_t_suffix text;
  v_r_suffix text;
  v_c_suffix text;
  v_w_suffix text;
  v_t_idempotency_def text;
begin
  perform absurd.validate_queue_name(p_queue_name);

  select storage_mode into v_storage_mode
  from absurd.queues
  where queue_name = p_queue_name;

  v_storage_mode := coalesce(v_storage_mode, 'unpartitioned');

  if v_storage_mode not in ('unpartitioned', 'partitioned') then
    raise exception 'Unsupported queue storage mode "%"', v_storage_mode;
  end if;

  if v_storage_mode = 'partitioned' then
    v_t_suffix := 'partition by range (task_id)';
    v_r_suffix := 'partition by range (run_id)';
    v_c_suffix := 'partition by range (task_id)';
    v_w_suffix := 'partition by range (run_id)';
    v_t_idempotency_def := 'idempotency_key text';
  else
    v_t_suffix := 'with (fillfactor=70)';
    v_r_suffix := 'with (fillfactor=70)';
    v_c_suffix := 'with (fillfactor=70)';
    v_w_suffix := '';
    v_t_idempotency_def := 'idempotency_key text unique';
  end if;

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid primary key,
        task_name text not null,
        params jsonb not null,
        headers jsonb,
        retry_strategy jsonb,
        max_attempts integer,
        cancellation jsonb,
        enqueue_at timestamptz not null default absurd.current_time(),
        first_started_at timestamptz,
        state text not null check (state in (''pending'', ''running'', ''sleeping'', ''completed'', ''failed'', ''cancelled'')),
        attempts integer not null default 0,
        last_attempt_run uuid,
        completed_payload jsonb,
        cancelled_at timestamptz,
        %s
     ) %s',
    't_' || p_queue_name,
    v_t_idempotency_def,
    v_t_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        run_id uuid primary key,
        task_id uuid not null,
        attempt integer not null,
        state text not null check (state in (''pending'', ''running'', ''sleeping'', ''completed'', ''failed'', ''cancelled'')),
        claimed_by text,
        claim_expires_at timestamptz,
        available_at timestamptz not null,
        wake_event text,
        event_payload jsonb,
        started_at timestamptz,
        completed_at timestamptz,
        failed_at timestamptz,
        result jsonb,
        failure_reason jsonb,
        created_at timestamptz not null default absurd.current_time(),
        claim_token uuid
     ) %s',
    'r_' || p_queue_name,
    v_r_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid not null,
        checkpoint_name text not null,
        state jsonb,
        status text not null default ''committed'',
        owner_run_id uuid,
        updated_at timestamptz not null default absurd.current_time(),
        event_name text,
        timeout_at timestamptz,
        primary key (task_id, checkpoint_name)
     ) %s',
    'c_' || p_queue_name,
    v_c_suffix
  );

  execute format(
    'create table if not exists absurd.%I (
        event_name text primary key,
        payload jsonb,
        emitted_at timestamptz not null default absurd.current_time(),
        emitted boolean not null default false
     )',
    'e_' || p_queue_name
  );

  execute format(
    'create table if not exists absurd.%I (
        task_id uuid not null,
        run_id uuid not null,
        step_name text not null,
        event_name text not null,
        timeout_at timestamptz,
        created_at timestamptz not null default absurd.current_time(),
        primary key (run_id, step_name)
     ) %s',
    'w_' || p_queue_name,
    v_w_suffix
  );

  if v_storage_mode = 'partitioned' then
    execute format(
      'create table if not exists absurd.%I (
          idempotency_key text primary key,
          task_id uuid not null
       )',
      'i_' || p_queue_name
    );
  end if;

  execute format(
    'create index if not exists %I on absurd.%I (state, available_at)',
    ('r_' || p_queue_name) || '_sai',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)',
    ('r_' || p_queue_name) || '_ti',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (claim_expires_at)
      where state = ''running''
        and claim_expires_at is not null',
    ('r_' || p_queue_name) || '_cei',
    'r_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)
      where cancellation is not null',
    ('t_' || p_queue_name) || '_ci',
    't_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (event_name)',
    ('w_' || p_queue_name) || '_eni',
    'w_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (task_id)',
    ('w_' || p_queue_name) || '_ti',
    'w_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (emitted_at)',
    ('e_' || p_queue_name) || '_eai',
    'e_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (event_name)
      where status = ''event_pending''',
    ('c_' || p_queue_name) || '_eni',
    'c_' || p_queue_name
  );

  execute format(
    'create index if not exists %I on absurd.%I (timeout_at)
      where status = ''event_pending''
        and timeout_at is not null',
    ('c_' || p_queue_name) || '_eti',
    'c_' || p_queue_name
  );

  if v_storage_mode = 'partitioned' then
    execute format(
      'create index if not exists %I on absurd.%I (task_id)',
      ('i_' || p_queue_name) || '_ti',
      'i_' || p_queue_name
    );

    perform absurd.ensure_partitions(p_queue_name);
  end if;
end;
$$;

create or replace function absurd._claim_task (
  p_queue_name text,
  p_worker_id text,
  p_claim_timeout integer,
  p_qty integer,
  p_fenced boolean
)
  returns table (
    run_id uuid,
    task_id uuid,
    attempt integer,
    task_name text,
    params jsonb,
    retry_strategy jsonb,
    max_attempts integer,
    headers jsonb,
    wake_event text,
    event_payload jsonb,
    claim_token uuid
  )
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_claim_timeout integer := greatest(coalesce(p_claim_timeout, 30), 0);
  v_worker_id text := coalesce(nullif(p_worker_id, ''), 'worker');
  v_qty integer := greatest(coalesce(p_qty, 1), 1);
  v_claim_until timestamptz := null;
  v_sql text;
  v_expired_run record;
  v_cancel_candidate record;
  v_expired_sweep_limit integer;
begin
  if v_claim_timeout > 0 then
    v_claim_until := v_now + make_interval(secs => v_claim_timeout);
  end if;

  -- Keep claim polling work bounded: process at most v_qty expired leases
  -- and event waits per claim call.
  v_expired_sweep_limit := greatest(v_qty, 1);

  perform absurd._resolve_expired_event_waits(
    p_queue_name,
    v_now,
    v_expired_sweep_limit
  );

  -- Apply cancellation rules before claiming.
  --
  -- Use cancel_task() so lock order stays consistent (runs first, task second)
  -- with complete_run()/fail_run().
  for v_cancel_candidate in
    execute format(
      'select task_id
         from absurd.%I
        where state in (''pending'', ''sleeping'', ''running'')
          and cancellation is not null
          and (
            (
              (cancellation->>''max_delay'')::bigint is not null
              and first_started_at is null
              and extract(epoch from ($1 - enqueue_at)) >= (cancellation->>''max_delay'')::bigint
            )
            or
            (
              (cancellation->>''max_duration'')::bigint is not null
              and first_started_at is not null
              and extract(epoch from ($1 - first_started_at)) >= (cancellation->>''max_duration'')::bigint
            )
          )
        order by task_id',
      't_' || p_queue_name
    )
  using v_now
  loop
    perform absurd.cancel_task(p_queue_name, v_cancel_candidate.task_id);
  end loop;

  for v_expired_run in
    execute format(
      'select run_id,
              claimed_by,
              claim_token,
              claim_expires_at,
              attempt
         from absurd.%I
        where state = ''running''
          and claim_expires_at is not null
          and claim_expires_at <= $1
        order by claim_expires_at, run_id
        limit $2
        for update skip locked',
      'r_' || p_queue_name
    )
  using v_now, v_expired_sweep_limit
  loop
    perform absurd.fail_run(
      p_queue_name,
      v_expired_run.run_id,
      jsonb_strip_nulls(jsonb_build_object(
        'name', '$ClaimTimeout',
        'message', 'worker did not finish task within claim interval',
        'workerId', v_expired_run.claimed_by,
        'claimExpiredAt', v_expired_run.claim_expires_at,
        'attempt', v_expired_run.attempt
      )),
      null,
      v_expired_run.claim_token
    );
  end loop;

  -- Maintenance can create an immediately-available retry using a later
  -- clock reading. Refresh now so that retry is not hidden until the next
  -- poll merely because this claim started a few milliseconds earlier.
  v_now := absurd.current_time();
  if v_claim_timeout > 0 then
    v_claim_until := v_now + make_interval(secs => v_claim_timeout);
  end if;

  v_sql := format(
    'with candidate as (
        select r.run_id
          from absurd.%1$I r
          join absurd.%2$I t on t.task_id = r.task_id
         where r.state in (''pending'', ''sleeping'')
           and t.state in (''pending'', ''sleeping'', ''running'')
           and r.available_at <= $1
         order by r.available_at, r.run_id
         limit $2
         for update skip locked
     ),
     updated as (
        update absurd.%1$I r
           set state = ''running'',
               claimed_by = $3,
               claim_token = case when $5 then gen_random_uuid() end,
               claim_expires_at = $4,
               started_at = $1,
               available_at = $1
         where run_id in (select run_id from candidate)
         returning r.run_id, r.task_id, r.attempt, r.claim_token
     ),
     task_upd as (
        update absurd.%2$I t
           set state = ''running'',
               attempts = greatest(t.attempts, u.attempt),
               first_started_at = coalesce(t.first_started_at, $1),
               last_attempt_run = u.run_id
          from updated u
         where t.task_id = u.task_id
         returning t.task_id
     )
     select
       u.run_id,
       u.task_id,
       u.attempt,
       t.task_name,
       t.params,
       t.retry_strategy,
       t.max_attempts,
       t.headers,
       r.wake_event,
       r.event_payload,
       u.claim_token
     from updated u
     join absurd.%1$I r on r.run_id = u.run_id
     join absurd.%2$I t on t.task_id = u.task_id
     order by r.available_at, u.run_id',
    'r_' || p_queue_name,
    't_' || p_queue_name
  );

  return query execute v_sql using v_now, v_qty, v_worker_id, v_claim_until, p_fenced;
end;
$$;

create or replace function absurd.complete_run (
  p_queue_name text,
  p_run_id uuid,
  p_state jsonb,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
  v_state text;
  v_now timestamptz := absurd.current_time();
begin
  execute format(
    'select task_id, state, claim_token
       from absurd.%I
      where run_id = $1
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_state, v_claim_token
  using p_run_id;

  if v_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;
  if v_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" not found in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_state <> 'running' then
    raise exception 'Run "%" is not currently running in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'update absurd.%I
        set state = ''completed'',
            claim_token = null,
            wake_event = null,
            event_payload = null,
            completed_at = $2,
            result = $3
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, v_now, p_state;

  execute format(
    'update absurd.%I
        set state = ''completed'',
            completed_payload = $2,
            last_attempt_run = $3
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id, p_state, p_run_id;

end;
$$;
create or replace function absurd.complete_run (
  p_queue_name text,
  p_run_id uuid,
  p_state jsonb default null
)
  returns void
  language sql
as $$
  select absurd.complete_run($1, $2, $3, null::uuid);
$$;

create or replace function absurd.schedule_run (
  p_queue_name text,
  p_run_id uuid,
  p_wake_at timestamptz,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
begin
  execute format(
    'select task_id, claim_token
       from absurd.%I
      where run_id = $1
        and state = ''running''
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_claim_token
  using p_run_id;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" is not currently running in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'update absurd.%I
        set state = ''sleeping'',
            claimed_by = null,
            claim_token = null,
            claim_expires_at = null,
            available_at = $2,
            wake_event = null,
            event_payload = null
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, p_wake_at;

  execute format(
    'update absurd.%I
        set state = ''sleeping''
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id;
end;
$$;
create or replace function absurd.schedule_run (
  p_queue_name text,
  p_run_id uuid,
  p_wake_at timestamptz
)
  returns void
  language sql
as $$
  select absurd.schedule_run($1, $2, $3, null::uuid);
$$;

create or replace function absurd.fail_run (
  p_queue_name text,
  p_run_id uuid,
  p_reason jsonb,
  p_retry_at timestamptz,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_task_id uuid;
  v_attempt integer;
  v_run_state text;
  v_retry_strategy jsonb;
  v_max_attempts integer;
  v_now timestamptz := absurd.current_time();
  v_next_attempt integer;
  v_delay_seconds double precision := 0;
  v_next_available timestamptz;
  v_first_started timestamptz;
  v_cancellation jsonb;
  v_max_duration bigint;
  v_task_cancel boolean := false;
  v_new_run_id uuid;
  v_task_state_after text;
  v_recorded_attempt integer;
  v_last_attempt_run uuid := p_run_id;
  v_cancelled_at timestamptz := null;
begin
  execute format(
    'select r.task_id, r.attempt, r.state, r.claim_token
       from absurd.%I r
      where r.run_id = $1
      for update',
    'r_' || p_queue_name
  )
  into v_task_id, v_attempt, v_run_state, v_claim_token
  using p_run_id;

  if v_run_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_task_id is null then
    raise exception 'Run "%" cannot be failed in queue "%"', p_run_id, p_queue_name;
  end if;

  if v_run_state not in ('running', 'sleeping') then
    raise exception 'Run "%" cannot be failed in queue "%"', p_run_id, p_queue_name;
  end if;

  execute format(
    'select retry_strategy, max_attempts, first_started_at, cancellation
       from absurd.%I
      where task_id = $1
      for update',
    't_' || p_queue_name
  )
  into v_retry_strategy, v_max_attempts, v_first_started, v_cancellation
  using v_task_id;

  execute format(
    'update absurd.%I
        set state = ''failed'',
            claim_token = null,
            wake_event = null,
            event_payload = null,
            failed_at = $2,
            failure_reason = $3
      where run_id = $1',
    'r_' || p_queue_name
  ) using p_run_id, v_now, p_reason;

  v_next_attempt := v_attempt + 1;
  v_task_state_after := 'failed';
  v_recorded_attempt := v_attempt;

  if v_max_attempts is null or v_next_attempt <= v_max_attempts then
    if p_retry_at is not null then
      v_next_available := p_retry_at;
    else
      -- Legacy tasks may contain retry strategies that predate validation. If
      -- one is invalid, fail the task permanently rather than wedging the queue.
      begin
        v_delay_seconds := absurd.retry_delay_seconds(v_retry_strategy, v_attempt);
        v_next_available := v_now + (v_delay_seconds * interval '1 second');
      exception
        when sqlstate 'AB003' then
          v_next_available := null;
      end;
    end if;

    if v_next_available < v_now then
      v_next_available := v_now;
    end if;

    if v_cancellation is not null then
      v_max_duration := (v_cancellation->>'max_duration')::bigint;
      if v_max_duration is not null and v_first_started is not null then
        if extract(epoch from (v_next_available - v_first_started)) >= v_max_duration then
          v_task_cancel := true;
        end if;
      end if;
    end if;

    if not v_task_cancel and v_next_available is not null then
      v_task_state_after := case when v_next_available > v_now then 'sleeping' else 'pending' end;
      v_new_run_id := absurd.portable_uuidv7();
      v_recorded_attempt := v_next_attempt;
      v_last_attempt_run := v_new_run_id;
      execute format(
        'insert into absurd.%I (run_id, task_id, attempt, state, available_at, wake_event, event_payload, result, failure_reason)
         values ($1, $2, $3, $4, $5, null, null, null, null)',
        'r_' || p_queue_name
      )
      using v_new_run_id, v_task_id, v_next_attempt, v_task_state_after, v_next_available;
    end if;
  end if;

  if v_task_cancel then
    v_task_state_after := 'cancelled';
    v_cancelled_at := v_now;
    v_recorded_attempt := greatest(v_recorded_attempt, v_attempt);
    v_last_attempt_run := p_run_id;
  end if;

  execute format(
    'update absurd.%I
        set state = $2,
            attempts = greatest(attempts, $3),
            last_attempt_run = $4,
            cancelled_at = coalesce(cancelled_at, $5)
      where task_id = $1',
    't_' || p_queue_name
  ) using v_task_id, v_task_state_after, v_recorded_attempt, v_last_attempt_run, v_cancelled_at;

end;
$$;
create or replace function absurd.fail_run (
  p_queue_name text,
  p_run_id uuid,
  p_reason jsonb,
  p_retry_at timestamptz default null
)
  returns void
  language sql
as $$
  select absurd.fail_run($1, $2, $3, $4, null::uuid);
$$;

create or replace function absurd.set_task_checkpoint_state (
  p_queue_name text,
  p_task_id uuid,
  p_step_name text,
  p_state jsonb,
  p_owner_run uuid,
  p_extend_claim_by integer,
  p_claim_token uuid
)
  returns void
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_now timestamptz := absurd.current_time();
  v_new_attempt integer;
  v_existing_attempt integer;
  v_existing_owner uuid;
  v_existing_status text;
  v_task_state text;
  v_run_state text;
begin
  if p_step_name is null or length(trim(p_step_name)) = 0 then
    raise exception 'step_name must be provided';
  end if;

  -- Establish the checkpoint-row lock before the run lock. Event resolution
  -- uses checkpoint -> wait -> run ordering, so taking run -> checkpoint here
  -- could deadlock with emit or timeout resolution.
  execute format(
    'insert into absurd.%I (
       task_id, checkpoint_name, state, status, owner_run_id, updated_at
     ) values ($1, $2, null, ''pending'', $3, $4)
     on conflict (task_id, checkpoint_name) do nothing',
    'c_' || p_queue_name
  ) using p_task_id, p_step_name, p_owner_run, v_now;

  execute format(
    'select status
       from absurd.%I
      where task_id = $1 and checkpoint_name = $2
      for update',
    'c_' || p_queue_name
  )
  into v_existing_status
  using p_task_id, p_step_name;

  if v_existing_status in ('event_pending', 'event_payload', 'event_timeout') then
    raise exception 'Checkpoint "%" is reserved for an event wait', p_step_name;
  end if;

  -- A sweep may fail this run while the checkpoint is waiting. Lock and
  -- recheck it before extending the lease or writing any checkpoint.
  execute format(
    'select r.attempt, r.state, t.state, r.claim_token
       from absurd.%I r
       join absurd.%I t on t.task_id = r.task_id
      where r.run_id = $1 and r.task_id = $2
      for update of r',
    'r_' || p_queue_name,
    't_' || p_queue_name
  )
  into v_new_attempt, v_run_state, v_task_state, v_claim_token
  using p_owner_run, p_task_id;

  if v_run_state = 'cancelled' or v_task_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;

  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_owner_run, p_queue_name);
  end if;

  if v_new_attempt is null then
    raise exception 'Run "%" not found for checkpoint', p_owner_run;
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  -- Extend the claim if requested
  if p_extend_claim_by is not null and p_extend_claim_by > 0 then
    execute format(
      'update absurd.%I
          set claim_expires_at = $2 + make_interval(secs => $3)
        where run_id = $1
          and state = ''running''
          and claim_expires_at is not null',
      'r_' || p_queue_name
    )
    using p_owner_run, v_now, p_extend_claim_by;
  end if;

  execute format(
    'select c.owner_run_id,
            r.attempt
       from absurd.%I c
       left join absurd.%I r on r.run_id = c.owner_run_id
      where c.task_id = $1
        and c.checkpoint_name = $2',
    'c_' || p_queue_name,
    'r_' || p_queue_name
  )
  into v_existing_owner, v_existing_attempt
  using p_task_id, p_step_name;

  if v_existing_owner is null or v_existing_attempt is null or v_new_attempt >= v_existing_attempt then
    execute format(
      'insert into absurd.%I (task_id, checkpoint_name, state, status, owner_run_id, updated_at)
       values ($1, $2, $3, ''committed'', $4, $5)
       on conflict (task_id, checkpoint_name)
       do update set state = excluded.state,
                     status = excluded.status,
                     owner_run_id = excluded.owner_run_id,
                     updated_at = excluded.updated_at',
      'c_' || p_queue_name
    ) using p_task_id, p_step_name, p_state, p_owner_run, v_now;
  end if;
end;
$$;
create or replace function absurd.set_task_checkpoint_state (
  p_queue_name text,
  p_task_id uuid,
  p_step_name text,
  p_state jsonb,
  p_owner_run uuid,
  p_extend_claim_by integer default null
)
  returns void
  language sql
as $$
  select absurd.set_task_checkpoint_state($1, $2, $3, $4, $5, $6, null::uuid);
$$;

create or replace function absurd.await_event_with_resolution (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer,
  p_claim_token uuid
)
  returns table (
    should_suspend boolean,
    resolution text,
    payload jsonb
  )
  language plpgsql
as $$
declare
  v_claim_token uuid;
  v_run_state text;
  v_run_attempt integer;
  v_task_state text;
  v_status text;
  v_state jsonb;
  v_owner_run_id uuid;
  v_owner_attempt integer;
  v_wait_event_name text;
  v_timeout_at timestamptz;
  v_proposed_timeout timestamptz;
  v_event_payload jsonb;
  v_event_emitted boolean;
  v_now timestamptz := absurd.current_time();
  v_actual_resolution text;
begin
  if p_event_name is null or length(trim(p_event_name)) = 0 then
    raise exception 'event_name must be provided';
  end if;
  if p_step_name is null or length(trim(p_step_name)) = 0 then
    raise exception 'step_name must be provided';
  end if;
  if p_timeout is not null then
    if p_timeout < 0 then
      raise exception 'timeout must be non-negative';
    end if;
    v_proposed_timeout := v_now + (p_timeout::double precision * interval '1 second');
  end if;

  -- Ensure the event row exists, then serialize with emit_event(). SQL NULL
  -- in e_.payload is only an internal unemitted value; e_.emitted is the
  -- authoritative emission marker.
  execute format(
    'insert into absurd.%I (event_name, payload, emitted_at, emitted)
     values ($1, null, ''epoch''::timestamptz, false)
     on conflict (event_name) do nothing',
    'e_' || p_queue_name
  ) using p_event_name;

  execute format(
    'select payload, emitted
       from absurd.%I
      where event_name = $1
      for share',
    'e_' || p_queue_name
  )
  into v_event_payload, v_event_emitted
  using p_event_name;

  -- Create the logical wait record if this is its first registration. The
  -- original event name and deadline are reused on every replay and retry.
  execute format(
    'insert into absurd.%I (
       task_id, checkpoint_name, state, status, owner_run_id, updated_at,
       event_name, timeout_at
     ) values ($1, $2, null, ''event_pending'', $3, $4, $5, $6)
     on conflict (task_id, checkpoint_name) do nothing',
    'c_' || p_queue_name
  ) using p_task_id, p_step_name, p_run_id, v_now, p_event_name, v_proposed_timeout;

  execute format(
    'select status, state, owner_run_id, event_name, timeout_at
       from absurd.%I
      where task_id = $1
        and checkpoint_name = $2
      for update',
    'c_' || p_queue_name
  )
  into v_status, v_state, v_owner_run_id, v_wait_event_name, v_timeout_at
  using p_task_id, p_step_name;

  -- Lock any existing registration before the run. This order is shared with
  -- emit and timeout resolution: event -> checkpoint -> wait -> run -> task.
  execute format(
    'select 1
       from absurd.%I
      where task_id = $1
        and step_name = $2
      for update',
    'w_' || p_queue_name
  ) using p_task_id, p_step_name;

  execute format(
    'select r.state, r.attempt, t.state, r.claim_token
       from absurd.%I r
       join absurd.%I t on t.task_id = r.task_id
      where r.run_id = $1 and r.task_id = $2
      for update of r',
    'r_' || p_queue_name,
    't_' || p_queue_name
  )
  into v_run_state, v_run_attempt, v_task_state, v_claim_token
  using p_run_id, p_task_id;

  if v_run_state is null then
    raise exception 'Run "%" not found while awaiting event', p_run_id;
  end if;
  if v_task_state = 'cancelled' or v_run_state = 'cancelled' then
    raise exception sqlstate 'AB001' using message = 'Task has been cancelled';
  end if;
  if v_run_state = 'failed' then
    raise exception sqlstate 'AB002' using message = format('Run "%s" has already failed in queue "%s"', p_run_id, p_queue_name);
  end if;

  perform absurd._check_claim(v_claim_token, p_claim_token);

  if v_run_state <> 'running' then
    raise exception 'Run "%" must be running to await events', p_run_id;
  end if;

  -- Ordinary checkpoints retain their attempt-visibility rules. Internal
  -- event_* records deliberately survive retries and are read only after the
  -- claim fence above.
  if v_status not in ('event_pending', 'event_payload', 'event_timeout')
     and v_owner_run_id is not null then
    execute format(
      'select attempt from absurd.%I where run_id = $1',
      'r_' || p_queue_name
    )
    into v_owner_attempt
    using v_owner_run_id;
    if v_owner_attempt is not null and v_owner_attempt > v_run_attempt then
      raise exception sqlstate 'AB004' using message = 'The worker claim has been lost';
    end if;
  end if;

  if v_status = 'event_payload' then
    if v_state is null then
      raise exception 'Recorded event payload for step "%" is SQL NULL', p_step_name;
    end if;
    execute format(
      'update absurd.%I set wake_event = null, event_payload = null where run_id = $1',
      'r_' || p_queue_name
    ) using p_run_id;
    return query select false, 'payload'::text, v_state;
    return;
  end if;

  if v_status = 'event_timeout' then
    execute format(
      'update absurd.%I set wake_event = null, event_payload = null where run_id = $1',
      'r_' || p_queue_name
    ) using p_run_id;
    return query select false, 'timeout'::text, null::jsonb;
    return;
  end if;

  if v_status = 'event_pending' then
    if v_wait_event_name is distinct from p_event_name then
      raise exception 'Event wait step "%" is already registered for event "%"',
        p_step_name, v_wait_event_name;
    end if;

    if v_event_emitted then
      v_actual_resolution := absurd._resolve_event_wait(
        p_queue_name, p_task_id, p_step_name, p_event_name,
        'payload', v_event_payload, v_now
      );
      execute format(
        'select state from absurd.%I where task_id = $1 and checkpoint_name = $2',
        'c_' || p_queue_name
      ) into v_state using p_task_id, p_step_name;
      execute format(
        'update absurd.%I set wake_event = null, event_payload = null where run_id = $1',
        'r_' || p_queue_name
      ) using p_run_id;
      return query select false, 'payload'::text, v_state;
      return;
    end if;

    if v_timeout_at is not null and v_timeout_at <= v_now then
      v_actual_resolution := absurd._resolve_event_wait(
        p_queue_name, p_task_id, p_step_name, p_event_name,
        'timeout', null, v_now
      );
      execute format(
        'update absurd.%I set wake_event = null, event_payload = null where run_id = $1',
        'r_' || p_queue_name
      ) using p_run_id;
      return query select false, 'timeout'::text, null::jsonb;
      return;
    end if;

    execute format(
      'insert into absurd.%I (task_id, run_id, step_name, event_name, timeout_at, created_at)
       values ($1, $2, $3, $4, $5, $6)
       on conflict (run_id, step_name)
       do update set event_name = excluded.event_name,
                     timeout_at = excluded.timeout_at,
                     created_at = excluded.created_at',
      'w_' || p_queue_name
    ) using p_task_id, p_run_id, p_step_name, p_event_name, v_timeout_at, v_now;

    execute format(
      'update absurd.%I
          set state = ''sleeping'',
              claimed_by = null,
              claim_token = null,
              claim_expires_at = null,
              available_at = coalesce($2, ''infinity''::timestamptz),
              wake_event = $3,
              event_payload = null
        where run_id = $1',
      'r_' || p_queue_name
    ) using p_run_id, v_timeout_at, p_event_name;

    execute format(
      'update absurd.%I set state = ''sleeping'' where task_id = $1',
      't_' || p_queue_name
    ) using p_task_id;

    return query select true, 'pending'::text, null::jsonb;
    return;
  end if;

  -- Compatibility with payload checkpoints written by older versions. JSON
  -- null is a real payload; SQL NULL is not and must never be returned as one.
  if v_state is not null then
    execute format(
      'update absurd.%I set wake_event = null, event_payload = null where run_id = $1',
      'r_' || p_queue_name
    ) using p_run_id;
    return query select false, 'payload'::text, v_state;
    return;
  end if;

  raise exception 'Checkpoint "%" for task "%" has no durable event resolution',
    p_step_name, p_task_id;
end;
$$;
create or replace function absurd.await_event_with_resolution (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer default null
)
  returns table (
    should_suspend boolean,
    resolution text,
    payload jsonb
  )
  language sql
as $$
  select * from absurd.await_event_with_resolution(
    $1, $2, $3, $4, $5, $6, null::uuid
  );
$$;

create or replace function absurd.await_event (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer,
  p_claim_token uuid
)
  returns table (
    should_suspend boolean,
    payload jsonb
  )
  language sql
as $$
  select should_suspend, payload
    from absurd.await_event_with_resolution($1, $2, $3, $4, $5, $6, $7);
$$;
create or replace function absurd.await_event (
  p_queue_name text,
  p_task_id uuid,
  p_run_id uuid,
  p_step_name text,
  p_event_name text,
  p_timeout integer default null
)
  returns table (
    should_suspend boolean,
    payload jsonb
  )
  language sql
as $$
  select should_suspend, payload
    from absurd.await_event_with_resolution($1, $2, $3, $4, $5, $6, null::uuid);
$$;

create or replace function absurd.emit_event (
  p_queue_name text,
  p_event_name text,
  p_payload jsonb default null
)
  returns void
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_payload jsonb := coalesce(p_payload, 'null'::jsonb);
  v_emitted_payload jsonb;
  v_emitted boolean;
  v_wait record;
begin
  if p_event_name is null or length(trim(p_event_name)) = 0 then
    raise exception 'event_name must be provided';
  end if;

  -- The event itself is immutable. Resolving waits is a separate, per-wait
  -- decision: every pending wait is broadcast to, but an already-recorded
  -- timeout or payload is never overwritten.
  execute format(
    'insert into absurd.%I as e (event_name, payload, emitted_at, emitted)
     values ($1, $2, $3, true)
     on conflict (event_name)
     do update set payload = excluded.payload,
                   emitted_at = excluded.emitted_at,
                   emitted = true
      where not e.emitted',
    'e_' || p_queue_name
  ) using p_event_name, v_payload, v_now;

  execute format(
    'select payload, emitted from absurd.%I where event_name = $1 for update',
    'e_' || p_queue_name
  )
  into v_emitted_payload, v_emitted
  using p_event_name;

  if not v_emitted then
    raise exception 'Event "%" could not be marked emitted', p_event_name;
  end if;

  for v_wait in
    execute format(
      'select task_id, checkpoint_name as step_name
         from absurd.%I
        where event_name = $1
          and status = ''event_pending''
        order by task_id, checkpoint_name',
      'c_' || p_queue_name
    )
    using p_event_name
  loop
    perform absurd._resolve_event_wait(
      p_queue_name,
      v_wait.task_id,
      v_wait.step_name,
      p_event_name,
      'payload',
      v_emitted_payload,
      v_now
    );
  end loop;
end;
$$;

create or replace function absurd.cancel_task (
  p_queue_name text,
  p_task_id uuid
)
  returns void
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_task_state text;
begin
  -- Lock active runs before the task row so cancel_task() uses the same
  -- lock acquisition order as complete_run()/fail_run().
  execute format(
    'select run_id
       from absurd.%I
      where task_id = $1
        and state not in (''completed'', ''failed'', ''cancelled'')
      order by run_id
      for update',
    'r_' || p_queue_name
  ) using p_task_id;

  execute format(
    'select state
       from absurd.%I
      where task_id = $1
      for update',
    't_' || p_queue_name
  )
  into v_task_state
  using p_task_id;

  if v_task_state is null then
    raise exception 'Task "%" not found in queue "%"', p_task_id, p_queue_name;
  end if;

  if v_task_state in ('completed', 'failed', 'cancelled') then
    return;
  end if;

  execute format(
    'update absurd.%I
        set state = ''cancelled'',
            cancelled_at = coalesce(cancelled_at, $2)
      where task_id = $1',
    't_' || p_queue_name
  ) using p_task_id, v_now;

  execute format(
    'update absurd.%I
        set state = ''cancelled'',
            claimed_by = null,
            claim_token = null,
            claim_expires_at = null,
            wake_event = null,
            event_payload = null
      where task_id = $1
        and state not in (''completed'', ''failed'', ''cancelled'')',
    'r_' || p_queue_name
  ) using p_task_id;

end;
$$;

create or replace function absurd.cleanup_events (
  p_queue_name text,
  p_ttl_seconds integer,
  p_limit integer default 1000
)
  returns integer
  language plpgsql
as $$
declare
  v_now timestamptz := absurd.current_time();
  v_cutoff timestamptz;
  v_deleted_count integer;
begin
  if p_ttl_seconds is null or p_ttl_seconds < 0 then
    raise exception 'TTL must be a non-negative number of seconds';
  end if;

  v_cutoff := v_now - (p_ttl_seconds * interval '1 second');

  execute format(
    'with to_delete as (
        select e.event_name
          from absurd.%1$I e
         where e.emitted
           and e.emitted_at < $1
           and not exists (
             select 1 from absurd.%2$I c
              where c.event_name = e.event_name
                and c.status = ''event_pending''
           )
         order by e.emitted_at
         limit $2
     ),
     del_events as (
        delete from absurd.%1$I e
         where e.event_name in (select event_name from to_delete)
         returning 1
     )
     select count(*) from del_events',
    'e_' || p_queue_name,
    'c_' || p_queue_name
  )
  into v_deleted_count
  using v_cutoff, p_limit;

  return v_deleted_count;
end;
$$;
