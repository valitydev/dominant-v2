-module(dmt_reference_cycles).

%% Cycles of references between domain objects, which the domain doesn't allow.

-export([find/3]).

-type object_ref() :: dmsl_domain_thrift:'Reference'().
-type cycle() :: [object_ref()].
-type visited() :: sets:set(object_ref()).

-export_type([object_ref/0]).
-export_type([cycle/0]).

%% @doc Cycles through the given objects at the version. A cycle lists its objects starting with
%% one of the given ones: each refers to the next one and the last one refers back to the first.
%% A new cycle has to go through an object changed in a commit, so only these need to be given.
-spec find(dmt_database:worker(), [object_ref()], dmt_object:version()) ->
    {ok, [cycle()]} | {error, dmt_database:db_error()}.
find(_Worker, [], _Version) ->
    {ok, []};
find(Worker, Refs, Version) ->
    case get_refs_in_cycles(Worker, Refs, Version) of
        {ok, InCycles} ->
            {ok, lists:reverse(lists:foldl(fun(Ref, Acc) -> add_cycle(Worker, Ref, Version, Acc) end, [], InCycles))};
        {error, _} = Error ->
            Error
    end.

%% Each cycle is listed once, though several of its objects may be given
-spec add_cycle(dmt_database:worker(), object_ref(), dmt_object:version(), [cycle()]) -> [cycle()].
add_cycle(Worker, Ref, Version, Cycles) ->
    case lists:any(fun(Cycle) -> lists:member(Ref, Cycle) end, Cycles) of
        true -> Cycles;
        false -> [get_cycle(Worker, Ref, Version) | Cycles]
    end.

-spec get_cycle(dmt_database:worker(), object_ref(), dmt_object:version()) -> cycle().
get_cycle(Worker, Start, Version) ->
    {found, Cycle} = walk(Worker, Start, [Start], Version, sets:new([{version, 2}])),
    Cycle.

%% Depth first from the last object of the path, until it leads back to Start
-spec walk(dmt_database:worker(), object_ref(), [object_ref(), ...], dmt_object:version(), visited()) ->
    {found, cycle()} | visited().
walk(Worker, Start, [Current | _] = Path, Version, Visited) ->
    {ok, References} = dmt_database:get_references_to(Worker, dmt_mapper:ref_to_string(Current), Version),
    lists:foldl(fun(Ref, Acc) -> walk_reference(Worker, Start, Path, Version, Ref, Acc) end, Visited, References).

-spec walk_reference(
    dmt_database:worker(),
    object_ref(),
    [object_ref(), ...],
    dmt_object:version(),
    object_ref(),
    {found, cycle()} | visited()
) ->
    {found, cycle()} | visited().
walk_reference(_Worker, _Start, _Path, _Version, _Ref, {found, _} = Found) ->
    Found;
walk_reference(_Worker, Start, Path, _Version, Start, _Visited) ->
    {found, lists:reverse(Path)};
walk_reference(Worker, Start, Path, Version, Ref, Visited) ->
    case sets:is_element(Ref, Visited) of
        true -> Visited;
        false -> walk(Worker, Start, [Ref | Path], Version, sets:add_element(Ref, Visited))
    end.

%% Of the given objects, those that reach themselves through active references at the version
-spec get_refs_in_cycles(dmt_database:worker(), [object_ref(), ...], dmt_object:version()) ->
    {ok, [object_ref()]} | {error, dmt_database:db_error()}.
get_refs_in_cycles(Worker, Refs, Version) ->
    Query = """
    WITH RECURSIVE
    LatestEdge AS (
        SELECT source_entity_id, target_entity_id, MAX(version) AS max_v
        FROM entity_relation
        WHERE version <= $2
        GROUP BY source_entity_id, target_entity_id
    ),
    ActiveRelations AS (
        SELECT e.source_entity_id, e.target_entity_id
        FROM entity_relation e
        JOIN LatestEdge le
            ON e.source_entity_id = le.source_entity_id
        AND e.target_entity_id = le.target_entity_id
        AND e.version = le.max_v
        WHERE e.is_active = TRUE
    ),
    -- Every entity reachable from each given one; UNION keeps each pair once, so cycles end
    Reachable AS (
        SELECT ar.source_entity_id AS start_id, ar.target_entity_id AS entity_id
        FROM ActiveRelations ar
        WHERE ar.source_entity_id = ANY($1::TEXT[])

        UNION

        SELECT r.start_id, ar.target_entity_id
        FROM Reachable r
        JOIN ActiveRelations ar ON ar.source_entity_id = r.entity_id
    )
    SELECT DISTINCT start_id
    FROM Reachable
    WHERE entity_id = start_id
    """,

    Params = [[dmt_mapper:ref_to_string(Ref) || Ref <- Refs], Version],
    case epg_pool:query(Worker, Query, Params) of
        {ok, _Columns, Rows} ->
            {ok, lists:sort([dmt_mapper:string_to_ref(ID) || {ID} <- Rows])};
        {error, Reason} ->
            {error, Reason}
    end.
