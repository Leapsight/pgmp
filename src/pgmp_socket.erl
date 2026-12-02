%% Copyright (c) 2022 Peter Morgan <peter.james.morgan@gmail.com>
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


-module(pgmp_socket).


-export([callback_mode/0]).
-export([handle_event/4]).
-export([init/1]).
-export([send/1]).
-export([start_link/1]).
-export([terminate/3]).
-export([upgrade/1]).
-import(pgmp_statem, [nei/1]).
-include_lib("kernel/include/inet.hrl").
-include_lib("kernel/include/logger.hrl").


start_link(Arg) ->
    gen_statem:start_link(?MODULE, [Arg], envy_gen:options(?MODULE)).


send(Arg) ->
    send_request(Arg, ?FUNCTION_NAME).


upgrade(Arg) ->
    send_request(Arg, ?FUNCTION_NAME).


send_request(Arg, Action) ->
    ?FUNCTION_NAME(Arg, Action, config(Action)).


send_request(Arg, Action, Config) ->
    send_request(
      maps:without(
        keys(Config),
        maybe_label(
          Arg#{request => {request, args(Action, Arg, Config)}}))).


maybe_label(#{requests := _, label := _} = Arg) ->
    Arg;

maybe_label(#{requests := _} = Arg) ->
    Arg#{label => ?MODULE};

maybe_label(Arg) ->
    Arg.


config(send) ->
    [data];

config(upgrade) ->
    [config].


keys(Config) ->
    lists:map(
      fun
          ({Key, _}) ->
              Key;

          (Key) ->
              Key
      end,
      Config).


args(Action, Arg, Config) ->
    lists:foldl(
      fun
          ({Parameter, Default}, A) ->
              A#{Parameter => maps:get(Parameter, Arg, Default)};

          (Parameter, A) ->
              A#{Parameter => maps:get(Parameter, Arg)}
      end,
      #{action => Action},
      Config).


send_request(#{label := _} = Arg) ->
    pgmp_statem:send_request(Arg);

send_request(Arg) ->
    pgmp_statem:send_request(Arg#{label => ?MODULE}).


init([Arg]) ->
    process_flag(trap_exit, true),
    {ok,
     disconnected,
     #{requests => gen_statem:reqids_new(),
       config => Arg,
       telemetry => #{db => #{system => postgresql}}}}.


callback_mode() ->
    handle_event_function.


handle_event({call, {Peer, _} = From},
             {request, #{action := send, data := Message}},
             connected,
             #{peer := Peer}) ->
    {keep_state_and_data,
     [nei({send, Message}), {reply, From, ok}]};

handle_event({call, {Peer, _} = From},
             {request, #{action := upgrade}},
             connected,
             #{socket := Socket, peer := Peer} = Data) ->
    case ssl:connect(
           Socket,
           [{verify, verify_none}]) of

        {ok, TLS} ->
            {keep_state, Data#{tls => TLS}, {reply, From, ok}};

        {error, Reason} = Error ->
            {stop_and_reply, Reason, {reply, From, Error}}
    end;

handle_event({call, {Peer, _}}, {request, _}, _, Data) ->
    {keep_state,
     Data#{peer => Peer},
     [postpone, nei(connect)]};

handle_event(internal,
             {telemetry, EventName, Measurements},
             _,
             _) ->
    {keep_state_and_data,
     nei({telemetry, EventName, Measurements, #{}})};

handle_event(internal,
             {telemetry, EventName, Measurements, Metadata},
             _,
             Data) ->
    ok = telemetry:execute(
           [pgmp, socket, EventName],
           Measurements,
           maps:merge(
             maps:with([peer, socket, telemetry], Data),
             Metadata)),
    keep_state_and_data;

handle_event(internal,
             {error, #{event := EventName,  reason := Reason}},
             _,
             Data) ->
    {next_state,
     limbo,
     Data,
     [nei({telemetry,
           error,
           #{count => 1},
           #{event => EventName, reason => Reason}}),

      {state_timeout,
       timer:seconds(
         backoff:rand_increment(
           pgmp_config:backoff(rand_increment))),
       {backoff, #{action => EventName, reason => Reason}}}]};

handle_event(internal, {send = EventName, Data}, _, #{tls := TLS}) ->
    case ssl:send(TLS, Data) of
        ok ->
            {keep_state_and_data,
             nei({telemetry,
                  EventName,
                  #{bytes => iolist_size(Data)}})};

        {error, Reason} ->
            {keep_state_and_data,
             nei({error, #{reason => Reason, event => EventName}})}
    end;

handle_event(internal, {send = EventName, Data}, _, #{socket := Socket}) ->
    case gen_tcp:send(Socket, Data) of
        ok ->
            {keep_state_and_data,
             nei({telemetry,
                  EventName,
                  #{bytes => iolist_size(Data)}})};

        {error, Reason} ->
            {keep_state_and_data,
             nei({error, #{reason => Reason, event => EventName}})}
    end;

handle_event(info,
             {tcp_closed, Socket},
             _,
             #{socket := Socket}) ->
    stop;

handle_event(info,
             {tcp, Socket, Received},
             _,
             #{socket := Socket} = Data) ->
    recv(Received, Data);

handle_event(info,
             {ssl_error, TLS, {tls_alert, _} = Reason},
             _,
             #{tls := TLS}) ->
    {stop, Reason};

handle_event(info,
             {ssl_closed, TLS},
             _,
             #{tls := TLS}) ->
    stop;

handle_event(info,
             {ssl, TLS, Received},
             _,
             #{tls := TLS} = Data) ->
    recv(Received, Data);

handle_event(info, {'DOWN', _, process, Peer, noproc}, _, #{peer := Peer}) ->
    stop;

handle_event(info, Msg, _, #{requests := Existing} = Data) ->
    case gen_statem:check_response(Msg, Existing, true) of
        {{reply, Reply}, Label, Updated} ->
            {keep_state,
             Data#{requests := Updated},
             nei({response, #{label => Label, reply => Reply}})};

        {{error, {Reason, _}}, _, UpdatedRequests} ->
            {stop, Reason, Data#{requests := UpdatedRequests}}
    end;

handle_event(internal, {response, #{label := pgmp_mm, reply :=  ok}}, _, _) ->
    keep_state_and_data;

handle_event(internal,
             connect,
             _,
             #{config := #{host := Host, port := Port}}) ->
    {keep_state_and_data,
     nei({connect,
          #{family => inet,
            port => Port,
            addr => addr(Host)}})};

handle_event(internal,
             {connect = EventName,
              #{family := Family, port := Port, addr := Addr} = SockAddr},
             _,
             #{telemetry := Telemetry} = Data) ->

    %% nodelay: each protocol message is a separate send (e.g. Parse, then
    %% Flush). With Nagle, the second waits for the server's delayed ACK,
    %% about 40 ms per round of small messages. The TLS upgrade wraps this
    %% same socket, so it applies to both.
    %%
    case gen_tcp:connect(SockAddr, [{mode, binary}, {nodelay, true}]) of
        {ok, Socket} ->
            {next_state,
             connected,
             Data#{partial => <<>>,
                   socket => Socket,
                   telemetry :=
                       Telemetry#{net => #{peer => #{name => Addr,
                                                     port => Port},
                                           sock => #{family => Family}}}},
             nei({telemetry, EventName, #{count => 1}})};

        {error, Reason} ->
            {keep_state_and_data,
             nei({error, #{reason => Reason, event => EventName}})}
    end;

handle_event(state_timeout, {backoff, _}, limbo, _) ->
    stop.


%% The reply to an SSLRequest is a single byte, sent on its own ahead
%% of any framed message.
%%
recv(Byte,
     #{peer := Peer, partial := <<>>, requests := Requests} = Data)
  when Byte == <<"S">>;
       Byte == <<"N">> ->
    {keep_state,
     Data#{requests := pgmp_mm:recv(
                         #{server_ref => Peer,
                           messages => [{ssl, Byte}],
                           requests => Requests})},
     nei({telemetry,
          ssl,
          #{count => 1, bytes => 1},
          #{tag => ssl}})};

%% Frame the whole packet in a single pass, off the gen_statem loop,
%% and hand the message machine one request for all of it. A result
%% set of n rows costs one transition and one request here, rather
%% than one of each per row.
%%
recv(Received,
     #{peer := Peer, partial := Partial, requests := Requests} = Data) ->
    Recv = nei({telemetry, recv, #{bytes => iolist_size(Received)}, #{}}),

    case frame(buffer(Partial, Received), []) of
        {[], Remainder} ->
            {keep_state, Data#{partial := Remainder}, Recv};

        {Messages, Remainder} ->
            {keep_state,
             Data#{partial := Remainder,
                   requests := pgmp_mm:recv(
                                 #{server_ref => Peer,
                                   messages => Messages,
                                   requests => Requests})},
             [Recv | tag_msg(Messages)]}
    end.


%% iolist_to_binary/1 returns a binary argument unchanged, so an empty
%% partial costs nothing, while [Partial, Received] copies.
%%
buffer(<<>>, Received) ->
    iolist_to_binary(Received);

buffer(Partial, Received) ->
    iolist_to_binary([Partial, Received]).


frame(<<Tag:1/signed-bytes,
        Length:32/signed,
        Message:(Length - 4)/bytes,
        Remainder/bytes>>,
      A) ->
    ?FUNCTION_NAME(
       Remainder,
       [{pgmp_message_tags:name(backend, Tag), Message} | A]);

frame(Partial, A) ->
    {lists:reverse(A), Partial}.


%% One telemetry event per distinct tag in the packet, rather than one
%% per message. The measurements of [pgmp, socket, tag_msg] are
%% counters, so a consumer that sums them sees the same totals.
%%
tag_msg(Messages) ->
    maps:fold(
      fun
          (Tag, Measurements, A) ->
              [nei({telemetry, tag_msg, Measurements, #{tag => Tag}}) | A]
      end,
      [],
      lists:foldl(
        fun
            ({Tag, Message}, A) ->
                maps:update_with(
                  Tag,
                  fun
                      (#{count := Count, bytes := Bytes}) ->
                          #{count => Count + 1,
                            bytes => Bytes + byte_size(Message)}
                  end,
                  #{count => 1, bytes => byte_size(Message)},
                  A)
        end,
        #{},
        Messages)).


terminate(_Reason, _State, #{socket := Socket}) ->
    _ = gen_tcp:close(Socket);

terminate(_Reason, _State, _Data) ->
    ok.


addr(Hostname) ->
    case inet:gethostbyname(binary_to_list(Hostname)) of
        {ok, #hostent{h_addr_list = Addresses}} ->
            pick_one(Addresses);

        {error, _} = Error ->
            Error
    end.


pick_one(L) ->
    lists:nth(rand:uniform(length(L)), L).
