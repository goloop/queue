-- A producer needs no write on a queue already visible to its snapshot.
-- Register missing names in a common order. A name registered after a
-- fixed snapshot can raise 40001 even with ON CONFLICT DO NOTHING.
CREATE FUNCTION @schema@.register_queues(routes text[]) RETURNS void
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog AS $$
DECLARE
    missing text[];
    candidate text;
BEGIN
    missing := ARRAY(
        SELECT r.route FROM (SELECT DISTINCT unnest(routes) AS route) AS r
        WHERE NOT EXISTS (SELECT FROM @schema@.queues AS q WHERE q.name = r.route)
        ORDER BY r.route COLLATE "C"
    );
    IF cardinality(missing) = 0 THEN RETURN; END IF;

    IF current_setting('transaction_isolation') IN ('repeatable read', 'serializable') THEN
        FOREACH candidate IN ARRAY missing LOOP
            BEGIN
                INSERT INTO @schema@.queues (name) VALUES (candidate)
                ON CONFLICT (name) DO NOTHING;
            EXCEPTION WHEN serialization_failure THEN
                -- Roll back only this registration. Other names still need
                -- registering and the jobs have their own conflict rules.
                NULL;
            END;
        END LOOP;
    ELSE
        INSERT INTO @schema@.queues (name) SELECT unnest(missing)
        ON CONFLICT (name) DO NOTHING;
    END IF;
END
$$;

-- Keep the contract and permissions of the existing insertion function.
CREATE OR REPLACE FUNCTION @schema@.insert_batch(
    kinds text[], routes text[], payloads jsonb[], metadata_list jsonb[], labels text[],
    pending_list boolean[], priorities smallint[], budgets integer[], timeouts bigint[],
    dues timestamptz[], tokens bytea[], expiries timestamptz[], state_lists text[],
    shared_states text[], stamp timestamptz, channel text
)
RETURNS TABLE (pos bigint, result @schema@.jobs, history json, duplicate boolean)
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog AS $$
DECLARE
    ids bigint[];
    added_count integer;
    winner_count integer;
BEGIN
    PERFORM @schema@.register_queues(routes);

    -- For a small replay a single snapshot can answer the entire request.
    -- A nonzero xmax can indicate an in-flight change, even a deletion.
    -- Leave those keys, previously claimed jobs and partial matches to
    -- the index conflict path. Generation zero has no attempt history.
    IF cardinality(kinds) <= 64 AND current_setting('transaction_isolation') = 'read committed' THEN
        RETURN QUERY
        WITH matched AS MATERIALIZED (
            SELECT p.ord, j AS job
            FROM unnest(kinds, tokens) WITH ORDINALITY AS p(kind, token, ord)
            JOIN @schema@.jobs AS j ON j.kind = p.kind AND j.unique_key = p.token
            WHERE j.unique_key IS NOT NULL AND j.state = ANY(j.unique_states)
                AND j.xmax = 0 AND j.generation = 0
        )
        SELECT m.ord, m.job, '[]'::json, true
        FROM matched m WHERE (SELECT count(*) FROM matched) = cardinality(kinds);
        IF FOUND THEN RETURN; END IF;
    END IF;

    ids := ARRAY(SELECT nextval((SELECT pg_get_serial_sequence('@schema@.jobs','id')::regclass))
                 FROM generate_series(1, cardinality(kinds)));
    stamp := COALESCE(stamp, clock_timestamp());
    RETURN QUERY
    WITH added AS (
        INSERT INTO @schema@.jobs AS j
            (id,kind,queue,args,metadata,tags,state,priority,max_attempts,timeout_ms,
             created_at,scheduled_at,unique_key,unique_states,unique_until)
        SELECT p.id,p.kind,p.route,p.args,p.meta,p.tags::text[],
            CASE WHEN p.pending THEN 'pending' WHEN p.due>stamp THEN 'scheduled' ELSE 'available' END,
            p.priority,p.budget,NULLIF(p.timeout_ms,0),stamp,COALESCE(p.due,stamp),
            p.token,COALESCE(shared_states,p.states::text[]),p.expiry
        FROM unnest(kinds,routes,payloads,metadata_list,labels,pending_list,priorities,
            budgets,timeouts,dues,tokens,expiries,ids,state_lists) WITH ORDINALITY
            AS p(kind,route,args,meta,tags,pending,priority,budget,timeout_ms,due,token,expiry,id,states,ord)
        ORDER BY p.kind COLLATE "C",p.token NULLS FIRST,p.ord
        ON CONFLICT (kind, unique_key) WHERE unique_key IS NOT NULL AND state = ANY(unique_states) DO NOTHING
        RETURNING j.id, j AS job
    )
    SELECT p.ord, a.job, '[]'::json, false
    FROM added AS a JOIN unnest(ids) WITH ORDINALITY AS p(id,ord) ON a.id = p.id;
    GET DIAGNOSTICS added_count = ROW_COUNT;
    IF channel IS NOT NULL AND added_count > 0 THEN PERFORM pg_notify(channel, 'wake'); END IF;
    IF added_count = cardinality(kinds) THEN RETURN; END IF;

    -- VOLATILE gives this read a fresh snapshot, including any winner
    -- that committed while the unique index was waiting.
    RETURN QUERY
    SELECT p.ord, j, COALESCE((
        SELECT json_agg(json_build_object(
            'Attempt', a.attempt, 'At', a.finished_at, 'Error', a.error_message)
            ORDER BY a.generation)
        FROM @schema@.attempts AS a
        WHERE a.job_id = j.id AND a.error_message IS NOT NULL AND a.finished_at IS NOT NULL
    ), '[]'::json), true
    FROM unnest(ids, kinds, tokens) WITH ORDINALITY AS p(id, kind, token, ord)
    JOIN @schema@.jobs AS j ON j.kind = p.kind AND j.unique_key = p.token AND j.id <> p.id
    WHERE j.unique_key IS NOT NULL AND j.state = ANY(j.unique_states);

    GET DIAGNOSTICS winner_count = ROW_COUNT;
    IF added_count + winner_count <> cardinality(kinds) THEN
        RAISE EXCEPTION 'queue: reservation changed during insertion' USING ERRCODE = 'Q0001';
    END IF;
END
$$;
