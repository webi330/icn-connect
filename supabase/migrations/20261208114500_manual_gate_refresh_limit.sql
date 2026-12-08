create schema if not exists private;
create table if not exists private.gate_refresh_limit (
  singleton boolean primary key check (singleton),
  next_refresh timestamptz not null
);
revoke all on private.gate_refresh_limit from public, anon, authenticated;
create or replace function public.claim_gate_refresh()
returns boolean language sql security definer set search_path = ''
as $$
  with claimed as (
    insert into private.gate_refresh_limit (singleton, next_refresh)
    values (true, statement_timestamp() + interval '60 seconds')
    on conflict (singleton) do update set next_refresh = excluded.next_refresh
      where private.gate_refresh_limit.next_refresh <= statement_timestamp()
    returning singleton
  )
  select exists(select 1 from claimed);
$$;
revoke all on function public.claim_gate_refresh() from public, anon, authenticated;
grant execute on function public.claim_gate_refresh() to service_role;