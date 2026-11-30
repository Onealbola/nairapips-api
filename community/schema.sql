-- Community owns only these tables. Trading, payment and account rules are untouched.
create table public.np_chat_members (
 subject text primary key, display_name text not null, is_staff boolean not null default false,
 suspended boolean not null default false, muted_until timestamptz, warning text,
 rules_version integer not null default 0, last_seen timestamptz not null default now(),
 last_reaction timestamptz, last_sent timestamptz, created_at timestamptz not null default now()
);
create table public.np_chat_rooms (
 id uuid primary key default gen_random_uuid(), slug text unique not null, name text not null,
 description text not null, kind text not null check(kind in ('public','announcement','support')),
 owner_subject text references public.np_chat_members(subject), locked boolean not null default false,
 attachments_enabled boolean not null default true, slow_seconds integer not null default 0 check(slow_seconds between 0 and 300),
 created_at timestamptz not null default now()
);
create unique index np_chat_one_support on public.np_chat_rooms(owner_subject) where kind='support';
create table public.np_chat_messages (
 id bigint generated always as identity primary key, room_id uuid not null references public.np_chat_rooms(id),
 author text not null references public.np_chat_members(subject), author_name text not null, staff_badge boolean not null,
 body text not null check(length(body)<=4000), nonce uuid not null, reply_id bigint references public.np_chat_messages(id),
 forwarded boolean not null default false, attachments jsonb not null default '[]', pinned boolean not null default false, deleted boolean not null default false,
 created_at timestamptz not null default now(), edited_at timestamptz, unique(author,nonce)
);
create index np_chat_room_history on public.np_chat_messages(room_id,id desc);
create index np_chat_rate on public.np_chat_messages(author,created_at desc);
create index np_chat_search on public.np_chat_messages using gin(to_tsvector('simple',body));
create table public.np_chat_files (
 id uuid primary key default gen_random_uuid(), room_id uuid not null references public.np_chat_rooms(id),
 owner_subject text not null references public.np_chat_members(subject), name text not null,
 mime text not null, bytes integer not null check(bytes between 1 and 8388608), path text unique not null,
 source_file_id uuid references public.np_chat_files(id), ready boolean not null default false, message_id bigint references public.np_chat_messages(id), created_at timestamptz not null default now()
);
create index np_chat_forward_source on public.np_chat_files(source_file_id) where source_file_id is not null;
create index np_chat_file_limit on public.np_chat_files(owner_subject,created_at desc);
create table public.np_chat_reactions (
 message_id bigint not null references public.np_chat_messages(id), subject text not null references public.np_chat_members(subject),
 emoji text not null check(emoji in ('👍','❤️','🔥','🎯','👏','😂','🙌','💯','🤝','🚀')),
 primary key(message_id,subject,emoji)
);
create table public.np_chat_reads (
 room_id uuid not null references public.np_chat_rooms(id), subject text not null references public.np_chat_members(subject),
 last_id bigint not null default 0, primary key(room_id,subject)
);
create table public.np_chat_blocks (subject text not null references public.np_chat_members(subject), target text not null references public.np_chat_members(subject),primary key(subject,target));
create table public.np_chat_typing (
 room_id uuid not null references public.np_chat_rooms(id), subject text not null references public.np_chat_members(subject),
 expires_at timestamptz not null, primary key(room_id,subject)
);
create table public.np_chat_reports (
 id uuid primary key default gen_random_uuid(), message_id bigint not null references public.np_chat_messages(id),
 reporter text not null references public.np_chat_members(subject), reason text not null check(length(reason) between 5 and 500),
 resolved boolean not null default false, created_at timestamptz not null default now(),unique(message_id,reporter)
);
create index np_chat_reports_open on public.np_chat_reports(resolved,created_at desc);
create table public.np_chat_audit (
 id bigint generated always as identity primary key, actor text not null, action text not null,
 target text, reason text, details jsonb, created_at timestamptz not null default now()
);
-- Notification-only public table: no messages, names, private room IDs or files.
create table public.np_chat_signals (channel text primary key, version uuid not null default gen_random_uuid(), updated_at timestamptz not null default now());
insert into public.np_chat_rooms(slug,name,description,kind) values
 ('lounge','Trader Lounge','Meet the community. Share wins, ideas and a little everyday conversation.','public'),
 ('trading','Trading Discussions','Charts, setups and learning together. Trading involves risk; respect different views.','public'),
 ('announcements','Official Announcements','Verified updates from the NairaPips team.','announcement'),
 ('help','Help Desk','General platform questions. Keep credentials, receipts and personal details in Private Support.','public');
insert into public.np_chat_signals(channel) select id::text from public.np_chat_rooms;
insert into public.np_chat_signals(channel) values ('rooms'),('private-support');
create function public.np_chat_signal() returns trigger language plpgsql set search_path='' as $$
declare rid uuid; k text;
begin
 if tg_table_name='np_chat_reactions' then select room_id into rid from public.np_chat_messages where id=coalesce(new.message_id,old.message_id);
 elsif tg_table_name in ('np_chat_messages','np_chat_typing') then rid:=coalesce(new.room_id,old.room_id);
 else k:='rooms'; end if;
 if rid is not null then select case when kind='support' then 'private-support' else id::text end into k from public.np_chat_rooms where id=rid;end if;
 if k is not null then insert into public.np_chat_signals(channel) values(k) on conflict(channel) do update set version=gen_random_uuid(),updated_at=now();end if;
 return null;
end $$;
create trigger np_chat_message_signal after insert or update on public.np_chat_messages for each row execute function public.np_chat_signal();
create trigger np_chat_reaction_signal after insert or delete on public.np_chat_reactions for each row execute function public.np_chat_signal();
create trigger np_chat_typing_signal after insert or update on public.np_chat_typing for each row execute function public.np_chat_signal();
create trigger np_chat_room_signal after insert or update on public.np_chat_rooms for each row execute function public.np_chat_signal();
create trigger np_chat_member_signal after update of suspended,muted_until,warning on public.np_chat_members for each row execute function public.np_chat_signal();

-- Only the server may call this transactional command handler. p_actor is supplied
-- by the existing signed trader/staff login, never by a browser request body.
create or replace function public.np_chat_command(p_actor jsonb,p_op text,p_data jsonb default '{}') returns jsonb
language plpgsql set search_path='' as $$
declare
 sub text:=p_actor->>'subject'; staff boolean:=coalesce((p_actor->>'staff')::boolean,false);
 writable boolean:=coalesce((p_actor->>'write')::boolean,false); manager boolean:=coalesce((p_actor->>'manage')::boolean,false);
 member public.np_chat_members; room public.np_chat_rooms; source_room public.np_chat_rooms; forward_msg public.np_chat_messages; msg public.np_chat_messages; f public.np_chat_files;
 rid uuid; mid bigint; target text; result jsonb; body text; files jsonb:='[]'; fid text; emo text; q text;
 before_id bigint; count_files integer; minutes integer;
begin
 if sub is null or length(sub)>120 or coalesce(p_actor->>'name','')='' then raise exception 'Authentication required' using errcode='P0001';end if;
 insert into public.np_chat_members(subject,display_name,is_staff) values(sub,left(p_actor->>'name',80),staff)
 on conflict(subject) do update set display_name=excluded.display_name,is_staff=excluded.is_staff;
 select * into member from public.np_chat_members where subject=sub for update;
 if member.suspended then raise exception 'Community access is suspended. Contact support.';end if;
 if p_op in ('bootstrap','heartbeat','history') then update public.np_chat_members set last_seen=now() where subject=sub;end if;
 if p_op='accept_rules' then update public.np_chat_members set rules_version=1 where subject=sub;return jsonb_build_object('accepted',true);end if;
 if p_op='bootstrap' then
  select coalesce(jsonb_agg(to_jsonb(r)||jsonb_build_object('owner_name',(select display_name from public.np_chat_members where subject=r.owner_subject),'unread',(select count(*) from public.np_chat_messages m where m.room_id=r.id and m.id>coalesce((select last_id from public.np_chat_reads where room_id=r.id and subject=sub),0) and m.author<>sub and not m.deleted and not exists(select 1 from public.np_chat_blocks b where b.subject=sub and b.target=m.author))) order by r.kind,r.created_at),'[]') into result
  from public.np_chat_rooms r where r.kind<>'support' or staff or r.owner_subject=sub;
  return jsonb_build_object('actor',p_actor,'member',to_jsonb(member),'rooms',result,'online',(select count(*) from public.np_chat_members where last_seen>now()-interval '90 seconds' and not suspended),'reports',case when manager then (select count(*) from public.np_chat_reports where not resolved) else 0 end);
 end if;
 if p_op='heartbeat' then return jsonb_build_object('online',(select count(*) from public.np_chat_members where last_seen>now()-interval '90 seconds' and not suspended));end if;
 if p_op='open_support' then
  if staff then raise exception 'Choose a trader conversation from the private support list';end if;
  insert into public.np_chat_rooms(slug,name,description,kind,owner_subject) values('support-'||replace(sub,':','-'),'Private Support','Only you and authorised NairaPips staff can read this conversation.','support',sub) on conflict(owner_subject) where kind='support' do nothing;
  return (select to_jsonb(r) from public.np_chat_rooms r where owner_subject=sub and kind='support');
 end if;
 if p_op='members' then
  if not manager then raise exception 'Community management permission is required';end if;
  q:=left(trim(coalesce(p_data->>'search','')),80);
  if coalesce(p_data->>'status','all') not in ('all','active','muted','suspended','not_joined') then raise exception 'Choose a valid member status';end if;
  select coalesce(jsonb_agg(to_jsonb(v) order by v.display_name,v.subject),'[]') into result from (
   select 'trader:'||t.id::text subject,coalesce(nullif(m.display_name,''),nullif(t.name,''),'Trader') display_name,
    coalesce(m.suspended,false) suspended,m.muted_until,m.warning,m.last_seen,m.created_at,
    case when m.suspended then 'suspended' when m.muted_until>now() then 'muted' when m.subject is null then 'not_joined' else 'active' end community_status
   from public.traders t left join public.np_chat_members m on m.subject='trader:'||t.id::text
   where (q='' or strpos(lower(coalesce(t.name,'')||' '||coalesce(m.display_name,'')),lower(q))>0)
    and (coalesce(p_data->>'status','all')='all' or
     case when m.suspended then 'suspended' when m.muted_until>now() then 'muted' when m.subject is null then 'not_joined' else 'active' end=p_data->>'status')
   order by display_name,t.id limit 40 offset least(10000,greatest(0,coalesce((p_data->>'offset')::int,0)))
  ) v;
  return result;
 end if;
 if p_op in ('reports','audit','moderate','resolve_report') then
  if not manager then raise exception 'Community management permission is required';end if;
  if p_op='audit' then return (select coalesce(jsonb_agg(to_jsonb(a) order by id desc),'[]') from (select audit.*,m.display_name target_name from public.np_chat_audit audit left join public.np_chat_members m on m.subject=audit.target order by audit.id desc limit 100) a);end if;
  if p_op='reports' then return (select coalesce(jsonb_agg(to_jsonb(a) order by created_at desc),'[]') from (select r.*,m.body,m.author,m.author_name,m.room_id from public.np_chat_reports r join public.np_chat_messages m on m.id=r.message_id where not r.resolved order by r.created_at desc limit 100) a);end if;
  if p_op='resolve_report' then
   update public.np_chat_reports set resolved=true where id=(p_data->>'id')::uuid returning to_jsonb(np_chat_reports) into result;
   if result is null then raise exception 'Report not found';end if;
   insert into public.np_chat_audit(actor,action,target) values(sub,'resolve_report',p_data->>'id');return result;
  end if;
  target:=p_data->>'target';body:=trim(coalesce(p_data->>'reason',''));
  if length(body)<5 or length(body)>500 then raise exception 'Add a moderation reason (5–500 characters)';end if;
  -- Moderators may restrict a registered trader before their first chat visit.
  insert into public.np_chat_members(subject,display_name,is_staff)
  select 'trader:'||t.id::text,coalesce(nullif(t.name,''),'Trader'),false from public.traders t where 'trader:'||t.id::text=p_data->>'target'
  on conflict(subject) do nothing;
  if target=sub or target not like 'trader:%' or not exists(select 1 from public.np_chat_members where subject=target and not is_staff) then raise exception 'Choose a trader community member';end if;
  if p_data->>'moderation_action'='warn' then update public.np_chat_members set warning=body where subject=target;
  elsif p_data->>'moderation_action'='mute' then
   minutes:=coalesce((p_data->>'minutes')::int,60);if minutes not between 1 and 10080 then raise exception 'Choose a mute duration between 1 minute and 7 days';end if;
   update public.np_chat_members set muted_until=now()+make_interval(mins=>minutes),warning=body where subject=target;
  elsif p_data->>'moderation_action'='suspend' then update public.np_chat_members set suspended=true,warning=body where subject=target;
  elsif p_data->>'moderation_action'='restore' then update public.np_chat_members set suspended=false,muted_until=null,warning=body where subject=target;
  else raise exception 'Unknown moderation action';end if;
  insert into public.np_chat_audit(actor,action,target,reason) values(sub,p_data->>'moderation_action',target,body);return jsonb_build_object('updated',true);
 end if;
 if p_op='block' then
  target:=p_data->>'target';if target=sub or not exists(select 1 from public.np_chat_members where subject=target and not is_staff) then raise exception 'Choose another trader';end if;
  if coalesce((p_data->>'blocked')::boolean,true) then insert into public.np_chat_blocks values(sub,target) on conflict do nothing;else delete from public.np_chat_blocks where subject=sub and np_chat_blocks.target=(p_data->>'target');end if;
  return jsonb_build_object('updated',true);
 end if;
 if p_op='blocks' then return (select coalesce(jsonb_agg(jsonb_build_object('subject',b.target,'name',m.display_name)),'[]') from public.np_chat_blocks b join public.np_chat_members m on m.subject=b.target where b.subject=sub);end if;
 if p_op='forward' then
  select * into forward_msg from public.np_chat_messages where id=(p_data->>'message_id')::bigint for share;
  if not found or forward_msg.deleted or exists(select 1 from public.np_chat_blocks b where b.subject=sub and b.target=forward_msg.author) then raise exception 'This message cannot be forwarded';end if;
  select * into source_room from public.np_chat_rooms where id=forward_msg.room_id;
  if source_room.kind='support' and (not staff and source_room.owner_subject is distinct from sub) then raise exception 'This conversation is private or unavailable';end if;
  if source_room.kind='support' and source_room.id is distinct from (p_data->>'room_id')::uuid then raise exception 'Private support messages must stay in their private conversation';end if;
  -- Content and attachment IDs always come from the authorised original, never the caller.
  p_data:=jsonb_build_object('room_id',p_data->>'room_id','nonce',p_data->>'nonce','body',forward_msg.body,
   'files',(select coalesce(jsonb_agg(v->>'id'),'[]') from jsonb_array_elements(forward_msg.attachments) v));
 end if;
 if p_data ? 'message_id' then
  mid:=(p_data->>'message_id')::bigint;select * into msg from public.np_chat_messages where id=mid;
  if not found then raise exception 'Message not found';end if;rid:=msg.room_id;
 elsif p_op='file' then
  select * into f from public.np_chat_files where id=(p_data->>'id')::uuid;
  if not found or not f.ready then raise exception 'Attachment not found';end if;rid:=f.room_id;
 else rid:=(p_data->>'room_id')::uuid;end if;
 select * into room from public.np_chat_rooms where id=rid;
 if not found or (room.kind='support' and not staff and room.owner_subject is distinct from sub) then raise exception 'This conversation is private or unavailable';end if;
 if p_op='file' then
  if f.message_id is null and f.owner_subject<>sub then raise exception 'Attachment not available';end if;
  if f.message_id is not null and (not exists(select 1 from public.np_chat_messages where id=f.message_id and not deleted) or exists(select 1 from public.np_chat_blocks where subject=sub and np_chat_blocks.target=f.owner_subject)) then raise exception 'Attachment no longer available';end if;
  return to_jsonb(f)||jsonb_build_object('path',coalesce((select root.path from public.np_chat_files root where root.id=f.source_file_id),f.path));
 end if;
 if p_op='history' then
  before_id:=coalesce((p_data->>'before')::bigint,9223372036854775807);q:=left(trim(coalesce(p_data->>'search','')),80);
  select coalesce(jsonb_agg(to_jsonb(h) order by id),'[]') into result from (
   select m.*,coalesce((select jsonb_agg(jsonb_build_object('emoji',v.emoji,'count',v.n,'mine',v.mine)) from (select emoji,count(*) n,bool_or(subject=sub) mine from public.np_chat_reactions where message_id=m.id group by emoji) v),'[]') reactions,
   case when m.reply_id is not null then (select jsonb_build_object('id',x.id,'name',x.author_name,'body',case when x.deleted or exists(select 1 from public.np_chat_blocks b where b.subject=sub and b.target=x.author) then 'Message unavailable' else left(x.body,120) end) from public.np_chat_messages x where x.id=m.reply_id and x.room_id=rid) end reply
   from public.np_chat_messages m where m.room_id=rid and m.id<before_id and (q='' or to_tsvector('simple',m.body)@@plainto_tsquery('simple',q))
   and not exists(select 1 from public.np_chat_blocks b where b.subject=sub and b.target=m.author) order by m.id desc limit 50
  ) h;
  if coalesce((p_data->>'mark_read')::boolean,false) and q='' and not (p_data ? 'before') then
   select max((v->>'id')::bigint) into mid from jsonb_array_elements(result) v;
   if mid is not null then insert into public.np_chat_reads values(rid,sub,mid) on conflict(room_id,subject) do update set last_id=greatest(np_chat_reads.last_id,excluded.last_id);end if;
  end if;
  return jsonb_build_object('messages',result,'pins',(select coalesce(jsonb_agg(to_jsonb(pin)),'[]') from (select m.id,m.author_name,m.body from public.np_chat_messages m where room_id=rid and pinned and not deleted and not exists(select 1 from public.np_chat_blocks b where b.subject=sub and b.target=m.author) order by id desc limit 5) pin),'room',to_jsonb(room),'typing',(select coalesce(jsonb_agg(m.display_name),'[]') from public.np_chat_typing t join public.np_chat_members m on m.subject=t.subject where t.room_id=rid and t.subject<>sub and t.expires_at>now() and not m.suspended and not exists(select 1 from public.np_chat_blocks b where b.subject=sub and b.target=t.subject)));
 end if;
 if p_op='read' then
  mid:=coalesce((p_data->>'last_id')::bigint,0);
  if mid>0 and not exists(select 1 from public.np_chat_messages where id=mid and room_id=rid) then raise exception 'Invalid read position';end if;
  insert into public.np_chat_reads values(rid,sub,mid) on conflict(room_id,subject) do update set last_id=greatest(np_chat_reads.last_id,excluded.last_id);return jsonb_build_object('read',true);
 end if;
 if p_op='room_settings' then
  if not manager then raise exception 'Community management permission is required';end if;
  if coalesce((p_data->>'slow_seconds')::int,0) not between 0 and 300 then raise exception 'Slow mode must be between 0 and 300 seconds';end if;
  update public.np_chat_rooms set locked=(p_data->>'locked')::boolean,attachments_enabled=(p_data->>'attachments_enabled')::boolean,slow_seconds=(p_data->>'slow_seconds')::int where id=rid;
  insert into public.np_chat_audit(actor,action,target,details) values(sub,'room_settings',rid::text,p_data);return jsonb_build_object('updated',true);
 end if;
 if p_op='report' then
  body:=trim(coalesce(p_data->>'reason',''));if length(body)<5 or length(body)>500 then raise exception 'Explain the report in 5–500 characters';end if;
  if (select count(*) from public.np_chat_reports where reporter=sub and created_at>now()-interval '1 day')>=30 then raise exception 'Daily report limit reached';end if;
  insert into public.np_chat_reports(message_id,reporter,reason) values(mid,sub,body) on conflict(message_id,reporter) do nothing;return jsonb_build_object('reported',true);
 end if;
 if p_op in ('remove','pin') then
  if p_op='pin' and not manager then raise exception 'Community management permission is required';end if;
  if p_op='remove' and msg.author<>sub and not manager then raise exception 'You can only remove your own messages';end if;
  insert into public.np_chat_audit(actor,action,target,details) values(sub,p_op,mid::text,to_jsonb(msg));
  if p_op='remove' then update public.np_chat_messages set deleted=true,body='',attachments='[]',pinned=false where id=mid;
  else update public.np_chat_messages set pinned=not pinned where id=mid and not deleted;end if;
  return jsonb_build_object('updated',true);
 end if;
 if member.muted_until>now() then raise exception 'You are temporarily muted. Please try again after the mute ends.';end if;
 if staff and not writable then raise exception 'Community edit permission is required';end if;
 if member.rules_version<1 then raise exception 'Please accept the community rules before posting';end if;
 if room.locked and not staff then raise exception 'This room is currently locked';end if;
 if room.kind='announcement' and not staff and p_op<>'react' then raise exception 'Only staff can post in Announcements';end if;
 if p_op='typing' then
  insert into public.np_chat_typing values(rid,sub,now()+interval '8 seconds') on conflict(room_id,subject) do update set expires_at=excluded.expires_at where np_chat_typing.expires_at<now()+interval '4 seconds';return jsonb_build_object('typing',true);
 end if;
 if p_op='reserve_file' then
  if not room.attachments_enabled then raise exception 'Attachments are disabled in this room';end if;
  if (select count(*) from public.np_chat_files where owner_subject=sub and created_at>now()-interval '1 day')>=20 then raise exception 'Daily attachment limit reached (20 files)';end if;
  insert into public.np_chat_files(room_id,owner_subject,name,mime,bytes,path) values(rid,sub,left(p_data->>'name',100),p_data->>'mime',(p_data->>'bytes')::int,p_data->>'path') returning to_jsonb(np_chat_files) into result;return result;
 end if;
 if p_op='file_ready' then
  update public.np_chat_files set ready=true where id=(p_data->>'id')::uuid and owner_subject=sub and room_id=rid returning to_jsonb(np_chat_files) into result;
  if result is null then raise exception 'Upload could not be confirmed';end if;return result;
 end if;
 if p_op='react' then
  if member.last_reaction>clock_timestamp()-interval '500 milliseconds' then raise exception 'Please wait a moment before reacting again';end if;
  update public.np_chat_members set last_reaction=clock_timestamp() where subject=sub;
  emo:=p_data->>'emoji';if msg.deleted then raise exception 'Message is unavailable';end if;
  if emo not in ('👍','❤️','🔥','🎯','👏','😂','🙌','💯','🤝','🚀') then raise exception 'Choose an available reaction';end if;
  delete from public.np_chat_reactions where message_id=mid and subject=sub and emoji=emo;
  if not found then insert into public.np_chat_reactions values(mid,sub,emo);end if;return jsonb_build_object('updated',true);
 end if;
 if p_op='edit' then
  body:=trim(coalesce(p_data->>'body',''));
  if msg.author<>sub or msg.deleted or msg.created_at<now()-interval '15 minutes' then raise exception 'You can edit your own messages for 15 minutes';end if;
  if length(body) not between 1 and 4000 then raise exception 'Use 1–4000 characters';end if;
  update public.np_chat_messages set body=trim(coalesce(p_data->>'body','')),edited_at=now() where id=mid;return jsonb_build_object('updated',true);
 end if;
 if p_op in ('send','forward') then
  select * into msg from public.np_chat_messages where author=sub and nonce=(p_data->>'nonce')::uuid;
  if found then return to_jsonb(msg);end if;
  body:=trim(coalesce(p_data->>'body',''));
  if length(body)>4000 then raise exception 'Use up to 4000 characters';end if;
  if jsonb_typeof(coalesce(p_data->'files','[]'))<>'array' or jsonb_array_length(coalesce(p_data->'files','[]'))>3 then raise exception 'Attach up to three files';end if;
  if member.last_sent>now()-interval '1 second' or (select count(*) from public.np_chat_messages where author=sub and created_at>now()-interval '1 minute')>=20 then raise exception 'Please slow down before sending another message';end if;
  if not staff and exists(select 1 from public.np_chat_messages where author=sub and room_id=rid and created_at>now()-make_interval(secs=>room.slow_seconds)) then raise exception 'Slow mode is active. Please wait before posting again.';end if;
  if (p_data->>'reply_id') is not null and not exists(select 1 from public.np_chat_messages where id=(p_data->>'reply_id')::bigint and room_id=rid and not deleted) then raise exception 'Reply to a message in this room';end if;
  for fid in select jsonb_array_elements_text(coalesce(p_data->'files','[]')) loop
   if p_op='forward' then
    select * into f from public.np_chat_files where id=fid::uuid and message_id=forward_msg.id and ready;
    if not found then raise exception 'Original attachment is unavailable';end if;
    if (select count(*) from public.np_chat_files where owner_subject=sub and created_at>now()-interval '1 day')>=20 then raise exception 'Daily attachment limit reached (20 files)';end if;
    -- A new room-scoped file record references the immutable original object. No re-upload.
    insert into public.np_chat_files(room_id,owner_subject,name,mime,bytes,path,ready,source_file_id)
    values(rid,sub,f.name,f.mime,f.bytes,gen_random_uuid()::text||'.'||split_part(f.path,'.',2),true,coalesce(f.source_file_id,f.id)) returning * into f;
   else
    select * into f from public.np_chat_files where id=fid::uuid and owner_subject=sub and room_id=rid and ready and message_id is null for update;
    if not found or files @> jsonb_build_array(jsonb_build_object('id',f.id)) then raise exception 'Choose a ready attachment uploaded to this room';end if;
   end if;
   files:=files||jsonb_build_array(jsonb_build_object('id',f.id,'name',f.name,'mime',f.mime,'bytes',f.bytes));
  end loop;
  if body='' and jsonb_array_length(files)=0 then raise exception 'Write a message or attach a file';end if;
  if jsonb_array_length(files)>0 and not room.attachments_enabled then raise exception 'Attachments are disabled in this room';end if;
  insert into public.np_chat_messages(room_id,author,author_name,staff_badge,body,nonce,reply_id,attachments,forwarded)
  values(rid,sub,member.display_name,staff,body,(p_data->>'nonce')::uuid,(p_data->>'reply_id')::bigint,files,p_op='forward') returning * into msg;
  update public.np_chat_files set message_id=msg.id where id in (select (v->>'id')::uuid from jsonb_array_elements(files) v);
  update public.np_chat_members set last_sent=now() where subject=sub;
  delete from public.np_chat_typing where room_id=rid and subject=sub;
  return to_jsonb(msg);
 end if;
 raise exception 'Unknown community action';
end $$;
-- No browser role can access conversations or invoke server commands directly.
do $$ declare t text;begin
 foreach t in array array['members','rooms','messages','files','reactions','reads','blocks','typing','reports','audit','signals'] loop
  execute format('alter table public.np_chat_%I enable row level security',t);
  execute format('revoke all on public.np_chat_%I from anon,authenticated',t);
  execute format('grant all on public.np_chat_%I to service_role',t);
 end loop;
end $$;
revoke all on function public.np_chat_command(jsonb,text,jsonb) from public,anon,authenticated;
grant execute on function public.np_chat_command(jsonb,text,jsonb) to service_role;
revoke all on function public.np_chat_signal() from public,anon,authenticated;
grant execute on function public.np_chat_signal() to service_role;
grant usage,select on sequence public.np_chat_messages_id_seq,public.np_chat_audit_id_seq to service_role;
grant select on public.np_chat_signals to anon,authenticated;
create policy np_chat_notification_only on public.np_chat_signals for select to anon,authenticated using(true);
alter publication supabase_realtime add table public.np_chat_signals;
insert into storage.buckets(id,name,public,file_size_limit,allowed_mime_types)
values('np-community-private','np-community-private',false,8388608,array['image/webp','application/pdf','text/plain','text/csv']) on conflict(id) do nothing;
-- Existing legacy storage policies are broad. This restrictive policy protects
-- ONLY this new bucket; existing uploads and payment buckets retain their behavior.
create policy np_chat_private_attachments on storage.objects as restrictive for all to anon,authenticated
using (bucket_id<>'np-community-private') with check(bucket_id<>'np-community-private');
