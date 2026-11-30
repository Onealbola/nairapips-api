-- All fixtures are new rows and are rolled back. No customer rows are edited.
begin;
do $$
declare
 a jsonb:='{"subject":"trader:forward-fixture-a","name":"Forward A","staff":false,"write":true}';
 b jsonb:='{"subject":"trader:forward-fixture-b","name":"Forward B","staff":false,"write":true}';
 r1 uuid; r2 uuid; original bigint; fid uuid:=gen_random_uuid(); copy_id uuid; nonce uuid:=gen_random_uuid(); out jsonb; again jsonb; got jsonb;
begin
 insert into public.np_chat_rooms(slug,name,description,kind) values('forward-fixture-one','One','Test','public') returning id into r1;
 insert into public.np_chat_rooms(slug,name,description,kind) values('forward-fixture-two','Two','Test','public') returning id into r2;
 perform public.np_chat_command(a,'accept_rules');perform public.np_chat_command(b,'accept_rules');
 insert into public.np_chat_messages(room_id,author,author_name,staff_badge,body,nonce,attachments) values(r1,a->>'subject','Forward A',false,'Original',gen_random_uuid(),jsonb_build_array(jsonb_build_object('id',fid,'name','photo.webp','mime','image/webp','bytes',100))) returning id into original;
 insert into public.np_chat_files(id,room_id,owner_subject,name,mime,bytes,path,ready,message_id) values(fid,r1,a->>'subject','photo.webp','image/webp',100,'forward-fixture.webp',true,original);
 out:=public.np_chat_command(b,'forward',jsonb_build_object('message_id',original,'room_id',r2,'nonce',nonce,'body','Forged','files','[]'::jsonb,'staff',true));
 if out->>'body'<>'Original' or not (out->>'forwarded')::boolean or out->>'author'<>b->>'subject' or (out->>'staff_badge')::boolean then raise exception 'FORWARD CONTENT/IDENTITY FAILED';end if;
 copy_id:=(out->'attachments'->0->>'id')::uuid;if copy_id=fid then raise exception 'FILE SCOPE NOT COPIED';end if;
 got:=public.np_chat_command(b,'file',jsonb_build_object('id',copy_id));if got->>'path'<>'forward-fixture.webp' or (got->>'room_id')::uuid<>r2 then raise exception 'FORWARDED IMAGE ACCESS FAILED';end if;
 again:=public.np_chat_command(b,'forward',jsonb_build_object('message_id',original,'room_id',r2,'nonce',nonce));if out->>'id'<>again->>'id' or (select count(*) from public.np_chat_files where source_file_id=fid)<>1 then raise exception 'FORWARD IDEMPOTENCY FAILED';end if;
end $$;
rollback;
select 'Forwarded photo, canonical content, identity and idempotence passed; rolled back' as result;
