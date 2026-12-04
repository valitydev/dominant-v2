-module(dmt_mapper).

-include_lib("epgsql/include/epgsql.hrl").

-export([to_marshalled_maps/2]).
-export([to_marshalled_maps/3]).
-export([marshall_object/1]).
-export([datetime_to_binary/1]).
-export([ref_to_string/1]).
-export([string_to_ref/1]).
-export([object_to_string/1]).
-export([string_to_object/1]).
-export([to_text_search_vector/2]).
-export([to_text_search_query/1]).
-export([to_string/1]).
-export([from_string/1]).

-type row() :: tuple().
-type transform_fun() :: fun((map()) -> term()).
%% `column/0` is opaque to hide the epgsql record shape from consumers and to
%% satisfy elvis's `no_spec_with_records` (record in spec) and
%% `private_data_types` (exported alias for a third-party record) rules.
-opaque column() :: #column{}.
%% Datetime as returned by epgsql for timestamp/timestamptz columns: the
%% seconds component is an integer (calendar:datetime/0) or a float.
-type datetime() :: calendar:datetime() | {calendar:date(), {0..23, 0..59, float()}}.

-export_type([
    row/0,
    transform_fun/0,
    column/0,
    datetime/0
]).

-spec to_marshalled_maps([column()], [row()]) -> [term()].
to_marshalled_maps(Columns, Rows) ->
    to_marshalled_maps(Columns, Rows, fun marshall_object/1).

-spec to_marshalled_maps([column()], [row()], transform_fun()) -> [term()].
to_marshalled_maps(Columns, Rows, TransformRowFun) ->
    ColNumbers = erlang:length(Columns),
    Seq = lists:seq(1, ColNumbers),
    lists:map(
        fun(Row) ->
            Data = lists:foldl(
                fun(Pos, Acc) ->
                    #column{name = Field, type = Type} = lists:nth(Pos, Columns),
                    Acc#{Field => convert(Type, erlang:element(Pos, Row))}
                end,
                #{},
                Seq
            ),
            TransformRowFun(Data)
        end,
        Rows
    ).

%% for reference https://github.com/epgsql/epgsql#data-representation
-spec convert(atom(), term()) -> term().
convert(timestamp, Value) ->
    datetime_to_binary(Value);
convert(timestamptz, Value) ->
    datetime_to_binary(Value);
convert(_Type, Value) ->
    Value.

-spec datetime_to_binary(datetime()) ->
    binary().
datetime_to_binary({Date, {Hour, Minute, Second}}) when is_float(Second) ->
    datetime_to_binary({Date, {Hour, Minute, trunc(Second)}});
datetime_to_binary(DateTime) ->
    UnixTime = genlib_time:daytime_to_unixtime(DateTime),
    genlib_rfc3339:format(UnixTime, second).

-spec marshall_object(map()) -> dmt_object:object().
marshall_object(#{
    <<"id">> := ID,
    <<"entity_type">> := Type,
    <<"version">> := Version,
    <<"data">> := Data,
    <<"created_at">> := CreatedAt,
    <<"is_active">> := IsActive
}) ->
    dmt_object:just_object(
        string_to_ref(ID),
        %% `entity_type` is stored as the domain object's type tag; restore it
        %% to the atom that `dmt_object:object_type()` expects (it is always a
        %% known tag, so `binary_to_existing_atom/2` is safe).
        binary_to_existing_atom(Type, utf8),
        Version,
        string_to_object(Data),
        CreatedAt,
        IsActive
    ).

-define(REF_TYPE, {struct, union, {dmsl_domain_thrift, 'Reference'}}).
-define(OBJECT_TYPE, {struct, union, {dmsl_domain_thrift, 'DomainObject'}}).

-spec ref_to_string(dmsl_domain_thrift:'Reference'()) -> binary().
ref_to_string({_Type, _} = Ref) ->
    thrift_term_to_string_(Ref, ?REF_TYPE).

-spec string_to_ref(binary() | string()) -> dmsl_domain_thrift:'Reference'().
string_to_ref(Str) ->
    string_to_thrift_term_(Str, ?REF_TYPE).

-spec object_to_string(dmsl_domain_thrift:'DomainObject'()) -> binary().
object_to_string({_Type, _} = Data) ->
    thrift_term_to_string_(Data, ?OBJECT_TYPE).

-spec string_to_object(binary() | string()) -> dmsl_domain_thrift:'DomainObject'().
string_to_object(Str) ->
    string_to_thrift_term_(Str, ?OBJECT_TYPE).

-spec to_text_search_vector(binary(), binary()) -> binary().
to_text_search_vector(TypeName, Bin) ->
    %% NOTE Turns object type name plus string containing nested json into
    %% space-separated string of words/lexems. Structural wrapper keys — the
    %% root type key and the "ref"/"data" envelope — are not indexed, but the
    %% type name itself and the contents of both ref and data are, so that an
    %% object remains searchable by its type, its reference (e.g. its ID) and
    %% its data.
    %% As example, this turns ~"my-object" and
    %%   {
    %%     "my-object": {
    %%       "ref": {
    %%         "id": "my-id"
    %%       },
    %%       "data": {
    %%         "hello": "world",
    %%         "test": 42
    %%       }
    %%     }
    %%   }
    %% into
    %%   my-object id my-id hello world test 42
    Json =
        case jsx:decode(Bin) of
            #{TypeName := Inner} -> Inner;
            Inner -> Inner
        end,
    Fragments =
        case Json of
            #{~"ref" := Ref, ~"data" := Data} ->
                [extract_searchable_text_from_term(Ref), extract_searchable_text_from_term(Data)];
            _ ->
                [extract_searchable_text_from_term(Json)]
        end,
    TextList = [S || S <- [unicode:characters_to_list(TypeName) | Fragments], S =/= ""],
    to_unaccented_lowercase(unicode:characters_to_binary(string:join(TextList, " "))).

%% @doc Constructs text-search query for full-text search with lexeme's prefix
%% matching and OR binding via semicolon (";") character.
-spec to_text_search_query(binary()) -> binary().
to_text_search_query(Query0) ->
    {ok, NoSpecialRE} = re:compile(~"['\"&|!()\\\\]", [unicode, ucp]),
    %% NOTE Whitespace is not excepted from replacement: every non-word
    %% character (tabs and newlines included) must become a plain space,
    %% since keywords are later split on the space character only and any
    %% other whitespace embedded in a keyword is a tsquery syntax error.
    {ok, OnlyWordsRE} = re:compile(~"[^\\p{L}\\p{N}\\-=]", [unicode, ucp]),
    QueryProcessorFun = fun(QueryPart0, Acc) ->
        QueryPart1 = re:replace(QueryPart0, NoSpecialRE, ~"", [global]),
        QueryPart2 = re:replace(QueryPart1, OnlyWordsRE, ~" ", [global]),
        QueryPart3 = iolist_to_binary(QueryPart2),
        case split_and_trim_into_keywords(QueryPart3) of
            [] ->
                Acc;
            [K, <<$=>>, V] ->
                [join_keywords_for_tsquery([K, V], ~" <-> ") | Acc];
            Keywords0 ->
                [join_keywords_for_tsquery(Keywords0, ~" & ") | Acc]
        end
    end,
    %% Query1 = genlib_string:to_lower(Query0),
    Query1 = to_unaccented_lowercase(Query0),
    Query2 = lists:foldl(QueryProcessorFun, [], binary:split(Query1, <<$;>>, [global, trim_all])),
    %% NOTE Parentheses can be used to enforce grouping of these operators. In
    %% the absence of parentheses, ! (NOT) binds most tightly, <-> (FOLLOWED BY)
    %% next most tightly, then & (AND), with | (OR) binding the least tightly.
    binary:join(lists:reverse(Query2), ~" | ").

-spec thrift_term_to_string_(term(), dmt_thrift:thrift_type()) -> binary().
thrift_term_to_string_(Term, ThriftType) ->
    dmt_json:encode(dmt_json:term_to_json(Term, ThriftType)).

-spec string_to_thrift_term_(binary() | string(), dmt_thrift:thrift_type()) -> term().
string_to_thrift_term_(Str, ThriftType) ->
    dmt_json:json_to_term(dmt_json:decode(Str), ThriftType).

-spec to_string(term()) -> binary().
to_string(A0) ->
    A1 = term_to_binary(A0),
    base64:encode(A1).

-spec from_string(binary() | string()) -> term().
from_string(B0) ->
    B1 = base64:decode(B0),
    binary_to_term(B1).

%% Process terms recursively and build a list of text fragments
-spec extract_text(term(), [string()]) -> [string()].
extract_text(Term, Acc) when is_binary(Term) ->
    % Convert binary to string safely
    case unicode:characters_to_list(Term) of
        {error, _, _} -> Acc;
        {incomplete, _, _} -> Acc;
        String -> [String | Acc]
    end;
extract_text(Term, Acc) when is_atom(Term) ->
    % Convert atoms to strings (except special atoms)
    case Term of
        undefined -> Acc;
        null -> Acc;
        _ -> [atom_to_list(Term) | Acc]
    end;
extract_text(Term, Acc) when is_integer(Term) ->
    % Convert integers to strings
    [integer_to_list(Term) | Acc];
extract_text(Term, Acc) when is_float(Term) ->
    % Convert floats to strings with reasonable precision
    [io_lib:format("~.2f", [Term]) | Acc];
extract_text(Term, Acc) when is_list(Term) ->
    % Check if it's a string (list of integers representing characters)
    case io_lib:printable_list(Term) of
        true ->
            % It's a printable string
            [Term | Acc];
        false ->
            % It's a list of other terms, process each one
            lists:foldl(fun(Item, AccIn) -> extract_text(Item, AccIn) end, Acc, Term)
    end;
extract_text(Term, Acc) when is_tuple(Term) ->
    % Convert tuple to list and process
    TupleAsList = tuple_to_list(Term),
    extract_text(TupleAsList, Acc);
extract_text(Term, Acc) when is_map(Term) ->
    % Process both keys and values in the map
    maps:fold(
        fun(K, V, AccIn) ->
            % Process key
            AccWithKey = extract_text(K, AccIn),
            % Process value
            extract_text(V, AccWithKey)
        end,
        Acc,
        Term
    );
extract_text(_, Acc) ->
    % Any other term type is ignored
    Acc.

%% Convert the accumulated list to a single string
-spec join_text_list([string()]) -> string().
join_text_list(TextList) ->
    string:join(lists:reverse(TextList), " ").

%% @doc Extract searchable text from an Erlang term and return as string
-spec extract_searchable_text_from_term(term()) -> string().
extract_searchable_text_from_term(Term) ->
    TextList = extract_text(Term, []),
    join_text_list(TextList).

-spec join_keywords_for_tsquery([binary()], binary()) -> binary().
join_keywords_for_tsquery(Keywords, JoinSeq) ->
    binary:join(lists:map(fun(KW) -> <<KW/binary, ":*">> end, Keywords), JoinSeq).

-spec split_and_trim_into_keywords(binary()) -> [binary()].
split_and_trim_into_keywords(Bin) ->
    lists:reverse(split_and_trim_into_keywords(Bin, <<>>, [])).

-spec split_and_trim_into_keywords(binary(), binary(), [binary()]) -> [binary()].
split_and_trim_into_keywords(<<>>, <<>>, Acc) ->
    Acc;
split_and_trim_into_keywords(<<>>, Keyword, Acc) ->
    [Keyword | Acc];
split_and_trim_into_keywords(<<$\s, Bin/binary>>, <<>>, Acc) ->
    split_and_trim_into_keywords(Bin, <<>>, Acc);
split_and_trim_into_keywords(<<$\s, Bin/binary>>, Keyword, Acc) ->
    split_and_trim_into_keywords(Bin, <<>>, [Keyword | Acc]);
split_and_trim_into_keywords(<<H:8, Bin/binary>>, Keyword, Acc) ->
    split_and_trim_into_keywords(Bin, <<Keyword/binary, H:8>>, Acc).

-spec to_unaccented_lowercase(binary()) -> binary().
to_unaccented_lowercase(Str0) ->
    {ok, Re} = re:compile("\\p{Mn}", [unicode]),
    Str1 = throw_if_bad_binary(unicode:characters_to_nfd_binary(Str0)),
    Str2 = re:replace(Str1, Re, "", [global]),
    Str3 = throw_if_bad_binary(unicode:characters_to_nfc_binary(Str2)),
    throw_if_bad_binary(unicode:characters_to_binary(string:lowercase(Str3))).

-spec throw_if_bad_binary(binary() | {error, _, _} | {incomplete, _, _}) -> binary() | no_return().
throw_if_bad_binary({error, _, _}) -> erlang:throw(bad_binary);
throw_if_bad_binary({incomplete, _, _}) -> erlang:throw(bad_binary);
throw_if_bad_binary(V) -> V.

-ifdef(TEST).

-include_lib("eunit/include/eunit.hrl").
-include_lib("damsel/include/dmsl_domain_thrift.hrl").

-spec test() -> _.

-spec stringify_ref_test_() -> _.
stringify_ref_test_() ->
    lists:flatten([
        [
            ?_assertEqual(String, ref_to_string(Ref)),
            ?_assertEqual(Ref, string_to_ref(String)),
            ?_assertEqual(Ref, string_to_ref(ref_to_string(Ref)))
        ]
     || {String, Ref} <- [
            {<<"{\"category\":{\"id\":1}}">>, {category, #domain_CategoryRef{id = 1}}},
            {<<"{\"dummy\":{\"id\":\"dummy id\"}}">>, {dummy, #domain_DummyRef{id = <<"dummy id">>}}}
        ]
    ]).

-spec stringify_object_test_() -> _.
stringify_object_test_() ->
    String =
        <<"{\"category\":{\"ref\":{\"id\":1},",
            "\"data\":{\"name\":\"name\",\"description\":\"description\",\"type\":\"test\"}}}">>,
    Object =
        {category, #domain_CategoryObject{
            ref = #domain_CategoryRef{id = 1},
            data = #domain_Category{name = <<"name">>, description = <<"description">>, type = test}
        }},
    [
        ?_assertEqual(String, object_to_string(Object)),
        ?_assertEqual(Object, string_to_object(String)),
        ?_assertEqual(Object, string_to_object(object_to_string(Object)))
    ].

%% NOTE Since JSON is decoded as map, ordering in output string is not
%% guaranteed to be the same w/ different Erlang versions, so multi-key
%% expectations are compared as sorted word sets.
-spec sorted_words(binary()) -> [binary()].
sorted_words(Bin) ->
    lists:sort(binary:split(Bin, ~" ", [global, trim_all])).

-spec to_text_search_vector_test_() -> _.
to_text_search_vector_test_() ->
    [
        ?_assertEqual(
            ~"my-object id my-id key значение с кириллицеи и акцентом е",
            to_text_search_vector(
                ~"my-object",
                ~"""
                {
                  "my-object": {
                    "ref": {
                      "id": "my-id"
                    },
                    "data": {
                      "KEY": "Значение с кириллицей и акцентом Ё"
                    }
                  }
                }
                """
            )
        ),
        ?_assertEqual(
            sorted_words(~"my-object id my-id hello world test 42"),
            sorted_words(
                to_text_search_vector(
                    ~"my-object",
                    ~"""
                    {
                      "my-object": {
                        "ref": {
                          "id": "my-id"
                        },
                        "data": {
                          "hello": "world",
                          "test": 42
                        }
                      }
                    }
                    """
                )
            )
        ),
        %% Root key not matching the type name: whole document is indexed
        %% as-is (wrapper keys included), type name still prepended.
        ?_assertEqual(
            sorted_words(~"other-root-key my-object data hello world test 42 ref id my-id"),
            sorted_words(
                to_text_search_vector(
                    ~"other-root-key",
                    ~"""
                    {
                      "my-object": {
                        "ref": {
                          "id": "my-id"
                        },
                        "data": {
                          "hello": "world",
                          "test": 42
                        }
                      }
                    }
                    """
                )
            )
        ),
        ?_assertEqual(
            sorted_words(~"my-object hello world test 42"),
            sorted_words(
                to_text_search_vector(
                    ~"my-object",
                    ~"""
                    {
                      "my-object": {
                        "hello": "world",
                        "test": 42
                      }
                    }
                    """
                )
            )
        ),
        %% Objects without any searchable data remain findable by type name.
        ?_assertEqual(
            ~"my-object",
            to_text_search_vector(
                ~"my-object",
                ~"""
                {}
                """
            )
        ),
        ?_assertEqual(
            ~"my-object string",
            to_text_search_vector(
                ~"my-object",
                ~"""
                "string"
                """
            )
        ),
        ?_assertEqual(
            ~"my-object",
            to_text_search_vector(
                ~"my-object",
                ~"""
                null
                """
            )
        )
    ].

-spec to_text_search_query_test_() -> _.
to_text_search_query_test_() ->
    [
        ?_assertEqual(~"test:*", to_text_search_query(~"test")),
        ?_assertEqual(~"hello:* & world:*", to_text_search_query(~"hello world")),
        ?_assertEqual(
            ~"this:* & and:* & that:* | something:* & else:*",
            to_text_search_query(~"this and that; something else")
        ),
        %% Respect the search phraze operator '<->' (followed by)
        ?_assertEqual(~"name:* <-> foo:*", to_text_search_query(~"name = foo")),
        ?_assertEqual(~"name=bar:*", to_text_search_query(~"name=bar")),
        ?_assertEqual(
            ~"weird-request:* & 42:* & special:* & symbols:*",
            to_text_search_query(~"wEiRd-(rEQuesT):::!%{42[+\\/   spEcIAL@#sym&bols")
        ),
        %% Tabs, newlines and other whitespace must act as keyword separators,
        %% otherwise they end up embedded in a lexeme and break to_tsquery.
        ?_assertEqual(~"hello:* & world:*", to_text_search_query(~"hello\tworld")),
        ?_assertEqual(
            ~"hello:* & world:* & again:*",
            to_text_search_query(~"hello\nworld\r\nagain")
        ),
        %% Query sanitized down to nothing yields an empty tsquery string,
        %% which Postgres accepts and matches no rows.
        ?_assertEqual(~"", to_text_search_query(~"!!!")),
        ?_assertEqual(~"", to_text_search_query(~"();; !"))
    ].

-endif.
