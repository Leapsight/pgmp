%% Copyright (c) 2023 Peter Morgan <peter.james.morgan@gmail.com>
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%% http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.


-module(pgmp_pbe_sync_SUITE).

%% Back-to-back extended-query cycles (parse, bind, execute, sync).
%%
%% Sync used to be answered before Sync was sent to the server, so the
%% caller's next parse could reach the connection while its
%% ReadyForQuery was still in flight; the connection then crashed.
%% These tests run in their own suite: they leave an unnamed prepared
%% statement on most pooled connections, which other suites' tests
%% (e.g. bind_without_parse_test) do not expect.


-compile(export_all).
-compile(nowarn_export_all).
-include_lib("common_test/include/ct.hrl").


all() ->
    common:all(?MODULE).


init_per_suite(Config) ->
    _ = application:load(pgmp),
    application:set_env(pgmp, pgmp_replication_enabled, false),
    {ok, _} = pgmp:start(),
    Table = alpha(5),
    [{command_complete,
      create_table}] = pgmp_connection_sync:query(
                         #{sql => io_lib:format(
                                    "create table ~s (k text primary key)",
                                    [Table])}),
    [{table, Table} | Config].


end_per_suite(Config) ->
    Table = ?config(table, Config),
    _ = pgmp_connection_sync:query(
          #{sql => iolist_to_binary(io_lib:format("drop table ~s cascade", [Table]))}),
    ok = application:stop(pgmp).


%% Extended-query cycles (parse, bind, execute, sync) back to back from one
%% process. The next parse must not reach the connection before
%% ReadyForQuery for the previous sync has been handled.
%%
pbe_sync_back_to_back_test(Config) ->
    Table = ?config(table, Config),
    lists:foreach(
      fun
          (_) ->
              K = alpha(5),

              [{parse_complete, []}] = pgmp_connection_sync:parse(
                                         #{sql => io_lib:format(
                                                    "insert into ~s (k) values ($1) returning *",
                                                    [Table])}),

              [{bind_complete, []}] = pgmp_connection_sync:bind(#{args => [K]}),

              [{row_description, _},
               {data_row, [K]},
               {command_complete,
                {insert, 1}}] =  pgmp_connection_sync:execute(#{}),

              ok = pgmp_connection_sync:sync(#{})
      end,
      lists:seq(1, 100)).


%% As above, from several processes at once, more than the pool size.
%%
pbe_sync_back_to_back_concurrent_test(Config) ->
    Self = self(),
    Pids = [spawn_link(
              fun
                  () ->
                      pbe_sync_back_to_back_test(Config),
                      Self ! {done, self()}
              end) || _ <- lists:seq(1, 8)],
    [receive {done, Pid} -> ok after 120_000 -> error(timeout) end || Pid <- Pids].


alpha(N) ->
    list_to_binary(pick(N, lists:seq($a, $z))).


pick(N, Pool) ->
    [lists:nth(rand:uniform(length(Pool)), Pool) || _ <- lists:seq(1, N)].
