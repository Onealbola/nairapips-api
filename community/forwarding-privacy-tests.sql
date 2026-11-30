begin;
do $$
declare
 a jsonb:='{"subject":"trader:forward-private-a","name":"A","staff":false,"write":true}';
 b jsonb:='{"subject":"trader:forward-private-b","name":"B","staff":false,"write":true}';
 viewer jsonb:='{"subject":"staff:forward-private-view","name":"Viewer","staff":true,"write":false}';
 muted jsonb:='{"subject":"trader:forward-private-muted","name":"Muted","staff":false,"write":true}';
 r uuid; secret uuid; locked uuid; m bigint; p bigint; gone bigint; failed boolean;
begin
 perform public.np_chat_command(a,'accept_rules');perform public.np_chat_command(b,'accept_rules');perform public.np_chat_command(viewer,'accept_rules');
 insert into public.np_chat_rooms(slug,name,description,kind) values('forward-private-public','Public','Test','public') returning id into r;
 insert into public.np_chat_rooms(slug,name,description,kind,owner_subject) values('forward-private-secret','Private','Test','support',a->>'subject') returning id into secret;
 insert into public.np_chat_rooms(slug,name,description,kind,locked) values('forward-private-locked','Locked','Test','public',true) returning id into locked;
 insert into public.np_chat_messages(room_id,author,author_name,staff_badge,body,nonce) values(r,a->>'subject','A',false,'Public',gen_random_uuid()) returning id into m;
 insert into public.np_chat_messages(room_id,author,author_name,staff_badge,body,nonce) values(secret,a->>'subject','A',false,'Private',gen_random_uuid()) returning id into p;
 insert into public.np_chat_messages(room_id,author,author_name,staff_badge,body,nonce,deleted) values(r,a->>'subject','A',false,'',gen_random_uuid(),true) returning id into gone;
 failed:=false;begin perform public.np_chat_command(b,'forward',jsonb_build_object('message_id',p,'room_id',r,'nonce',gen_random_uuid()));exception when raise_exception then failed:=true;end;if not failed then raise exception 'PRIVATE SOURCE LEAK';end if;
 failed:=false;begin perform public.np_chat_command(a,'forward',jsonb_build_object('message_id',p,'room_id',r,'nonce',gen_random_uuid()));exception when raise_exception then failed:=true;end;if not failed then raise exception 'PRIVATE CONTENT PUBLISHED';end if;
 failed:=false;begin perform public.np_chat_command(b,'forward',jsonb_build_object('message_id',m,'room_id',secret,'nonce',gen_random_uuid()));exception when raise_exception then failed:=true;end;if not failed then raise exception 'PRIVATE TARGET LEAK';end if;
 failed:=false;begin perform public.np_chat_command(viewer,'forward',jsonb_build_object('message_id',m,'room_id',r,'nonce',gen_random_uuid()));exception when raise_exception then failed:=true;end;if not failed then raise exception 'READ ONLY FORWARD';end if;
 failed:=false;begin perform public.np_chat_command(b,'forward',jsonb_build_object('message_id',m,'room_id',locked,'nonce',gen_random_uuid()));exception when raise_exception then failed:=true;end;if not failed then raise exception 'LOCKED TARGET FORWARD';end if;
 failed:=false;begin perform public.np_chat_command(b,'forward',jsonb_build_object('message_id',gone,'room_id',r,'nonce',gen_random_uuid()));exception when raise_exception then failed:=true;end;if not failed then raise exception 'DELETED SOURCE FORWARD';end if;
 insert into public.np_chat_members(subject,display_name,is_staff,rules_version,muted_until) values(muted->>'subject','Muted',false,1,now()+interval '1 hour');
 failed:=false;begin perform public.np_chat_command(muted,'forward',jsonb_build_object('message_id',m,'room_id',r,'nonce',gen_random_uuid()));exception when raise_exception then failed:=true;end;if not failed then raise exception 'MUTED FORWARD';end if;
 insert into public.np_chat_blocks values(b->>'subject',a->>'subject');
 failed:=false;begin perform public.np_chat_command(b,'forward',jsonb_build_object('message_id',m,'room_id',r,'nonce',gen_random_uuid()));exception when raise_exception then failed:=true;end;if not failed then raise exception 'BLOCKED SOURCE FORWARD';end if;
end $$;
rollback;
select 'Private source/target, read-only, locked, deleted and blocked forwarding restrictions passed; rolled back' as result;
