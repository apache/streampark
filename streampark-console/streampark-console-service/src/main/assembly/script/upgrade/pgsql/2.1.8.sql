/*
* Licensed to the Apache Software Foundation (ASF) under one or more
* contributor license agreements.  See the NOTICE file distributed with
* this work for additional information regarding copyright ownership.
* The ASF licenses this file to You under the Apache License, Version 2.0
* (the "License"); you may not use this file except in compliance with
* the License.  You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
*/

ALTER TABLE "public"."t_user"
    ALTER COLUMN "password" TYPE varchar(255) collate "pg_catalog"."default";

insert into "public"."t_menu" values (130403, 130400, 'delete cluster', null, null, 'cluster:delete', null, '1', '1', null, now(), now());
insert into "public"."t_role_menu" (role_id, menu_id) values (100002, 130403);

insert into "public"."t_menu" values (130201, 130200, 'alert view', null, null, 'alert:view', null, '1', '1', null, now(), now());
insert into "public"."t_menu" values (130202, 130200, 'alert add', null, null, 'alert:add', null, '1', '1', null, now(), now());
insert into "public"."t_menu" values (130203, 130200, 'alert update', null, null, 'alert:update', null, '1', '1', null, now(), now());
insert into "public"."t_menu" values (130204, 130200, 'alert delete', null, null, 'alert:delete', null, '1', '1', null, now(), now());
insert into "public"."t_menu" values (130301, 130300, 'env create', null, null, 'env:create', null, '1', '1', null, now(), now());
insert into "public"."t_menu" values (130302, 130300, 'env update', null, null, 'env:update', null, '1', '1', null, now(), now());
insert into "public"."t_menu" values (130303, 130300, 'env delete', null, null, 'env:delete', null, '1', '1', null, now(), now());
insert into "public"."t_role_menu" (role_id, menu_id) values (100002, 130201);
insert into "public"."t_role_menu" (role_id, menu_id) values (100002, 130202);
insert into "public"."t_role_menu" (role_id, menu_id) values (100002, 130203);
insert into "public"."t_role_menu" (role_id, menu_id) values (100002, 130204);
insert into "public"."t_role_menu" (role_id, menu_id) values (100002, 130301);
insert into "public"."t_role_menu" (role_id, menu_id) values (100002, 130302);
insert into "public"."t_role_menu" (role_id, menu_id) values (100002, 130303);

-- Preserve the application-supplied modification time.
drop trigger if exists "streampark_t_flink_app_modify_time_tri" on "public"."t_flink_app";
