-module(dmt_repository).

-include_lib("damsel/include/dmsl_domain_conf_v2_thrift.hrl").

%% API

-export([commit/3]).
-export([commit_lock_key/0]).
-export([get_object/3]).
-export([get_object_with_references/3]).
-export([get_objects/3]).
-export([get_snapshot/2]).
-export([get_latest_version/0]).
-export([get_object_history/2]).
-export([get_all_objects_history/1]).
-export([search_objects/1]).
-export([search_full_objects/1]).
-export([filter_search_results/1]).
-export([get_related_graph/1]).
-export([get_multiple_related_graph/1]).
-export([search_related_graph/1]).

-type version_reference() :: dmsl_domain_conf_v2_thrift:'VersionReference'().
-type object_ref() :: dmsl_domain_thrift:'Reference'().
-type domain_object() :: dmsl_domain_thrift:'DomainObject'().
-type operation() :: dmsl_domain_conf_v2_thrift:'Operation'().

-export_type([
    version_reference/0,
    object_ref/0,
    domain_object/0,
    operation/0,
    commit_error/0
]).
-type final_operation() ::
    {insert, dmsl_domain_conf_v2_thrift:'FinalInsertOp'()}
    | {update, dmsl_domain_conf_v2_thrift:'UpdateOp'()}
    | {remove, dmsl_domain_conf_v2_thrift:'RemoveOp'()}.
-type relations_changes() :: #{object_ref() => [object_ref()]}.
-type node_map() :: #{atom() => term()}.
%% Error shapes `commit/3` can return. These are normalised by
%% `normalize_commit_error/1`, which maps each thrown payload to one of the
%% alternatives below and raises on anything unexpected, so the set is closed.
-type commit_operation_error() ::
    {conflict,
        {object_not_found, object_ref()}
        | {object_needs_reference, domain_object()}
        | {forced_id_exists, object_ref()}}
    | {invalid, dmt_domain:operation_invalid()}.
-type commit_error() ::
    {conflict, binary()}
    | {operation_error, commit_operation_error()}
    | {object_update_too_old, {object_ref(), dmt_object:version()}}
    | author_not_found
    | version_not_found
    | commit_lock_timeout
    | binary()
    | dmt_database:db_error().
-type commit_acc() :: {
    dmt_database:worker(),
    dmt_object:version(),
    dmt_object:version(),
    relations_changes(),
    [final_operation()],
    [domain_object()],
    [object_ref()]
}.

%%

-spec get_object(dmt_database:worker(), version_reference(), object_ref()) ->
    {ok, dmsl_domain_conf_v2_thrift:'VersionedObject'()}
    | {error, {object_not_found, object_ref()} | version_not_found | term()}.
get_object(Worker, {version, V}, ObjectRef) ->
    case get_target_object(Worker, ObjectRef, V) of
        {ok, #{data := Data} = Object} ->
            {ok, #domain_conf_v2_VersionedObject{
                info = marshall_to_object_info(Object),
                object = Data
            }};
        {error, Reason} ->
            {error, Reason}
    end;
get_object(Worker, {head, #domain_conf_v2_Head{}}, ObjectRef) ->
    case get_latest_target_object(Worker, ObjectRef) of
        {ok, #{
            version := Version,
            data := Data,
            created_at := CreatedAt,
            created_by := CreatedBy
        }} ->
            {ok, #domain_conf_v2_VersionedObject{
                info = #domain_conf_v2_VersionedObjectInfo{
                    version = Version,
                    changed_at = CreatedAt,
                    changed_by = CreatedBy
                },
                object = Data
            }};
        {error, Reason} ->
            {error, Reason}
    end.

-spec get_object_with_references(dmt_database:worker(), version_reference(), object_ref()) ->
    {ok, dmsl_domain_conf_v2_thrift:'VersionedObjectWithReferences'()}
    | {error, {object_not_found, object_ref()} | version_not_found | term()}.
get_object_with_references(Worker, {version, V}, ObjectRef) ->
    case get_target_object(Worker, ObjectRef, V) of
        {ok, #{data := Data} = Object} ->
            ObjectRefString = dmt_mapper:ref_to_string(ObjectRef),
            {ok, ReferencedByRefs} = dmt_database:get_referenced_by(Worker, ObjectRefString, V),
            {ok, ReferencesToRefs} = dmt_database:get_references_to(Worker, ObjectRefString, V),

            {ok, ReferencedBy} = get_objects(
                Worker, {version, V}, ordsets:from_list(ReferencedByRefs)
            ),
            {ok, ReferencesTo} = get_objects(
                Worker, {version, V}, ordsets:from_list(ReferencesToRefs)
            ),

            {ok, #domain_conf_v2_VersionedObjectWithReferences{
                object =
                    #domain_conf_v2_VersionedObject{
                        info = marshall_to_object_info(Object),
                        object = Data
                    },
                referenced_by = ordsets:from_list(ReferencedBy),
                references_to = ordsets:from_list(ReferencesTo)
            }};
        {error, Reason} ->
            {error, Reason}
    end;
get_object_with_references(Worker, {head, #domain_conf_v2_Head{}}, ObjectRef) ->
    {ok, Version} = dmt_database:get_latest_version(Worker),
    get_object_with_references(Worker, {version, Version}, ObjectRef).

-spec get_objects(dmt_database:worker(), version_reference(), [object_ref()] | ordsets:ordset(object_ref())) ->
    {ok, [dmsl_domain_conf_v2_thrift:'VersionedObject'()]}
    | {error, version_not_found | term()}.
get_objects(Worker, {version, V}, ObjectRefs) ->
    case dmt_database:check_version_exists(Worker, V) of
        {ok, true} ->
            % Convert references to strings
            StringRefs = lists:map(fun dmt_mapper:ref_to_string/1, ObjectRefs),
            % Get objects from database
            case dmt_database:get_objects(Worker, StringRefs, V) of
                {ok, Objects0} ->
                    Objects1 = sort_objects_by_ids(Objects0, ObjectRefs),
                    % Add created_by information to objects
                    {ok, EnrichedObjects} = add_created_by_to_objects(Worker, Objects1),
                    % Map each object to VersionedObject format
                    VersionedObjects = [
                        #domain_conf_v2_VersionedObject{
                            info = marshall_to_object_info(Object),
                            object = maps:get(data, Object)
                        }
                     || Object <- EnrichedObjects
                    ],
                    {ok, VersionedObjects};
                {error, Reason} ->
                    {error, Reason}
            end;
        {ok, false} ->
            {error, version_not_found}
    end;
get_objects(Worker, {head, #domain_conf_v2_Head{}}, ObjectRefs) ->
    % For head, we need to get the latest version first
    case dmt_database:get_latest_version(Worker) of
        {ok, LatestVersion} ->
            get_objects(Worker, {version, LatestVersion}, ObjectRefs);
        {error, Reason} ->
            {error, Reason}
    end.

-spec get_snapshot(dmt_database:worker(), version_reference()) ->
    {ok, dmsl_domain_conf_v2_thrift:'Snapshot'()}
    | {error, version_not_found | term()}.
get_snapshot(Worker, {head, #domain_conf_v2_Head{}}) ->
    case dmt_database:get_latest_version(Worker) of
        {ok, LatestVersion} ->
            get_snapshot(Worker, {version, LatestVersion});
        {error, Reason} ->
            {error, Reason}
    end;
get_snapshot(Worker, {version, Version}) ->
    case dmt_database:check_version_exists(Worker, Version) of
        {ok, true} ->
            case dmt_database:get_all_objects(Worker, Version) of
                {ok, Objects} ->
                    {ok, #{
                        created_at := CreatedAt,
                        created_by := AuthorID
                    }} = dmt_database:get_version(Worker, Version),
                    {ok, Author} = dmt_author:get(AuthorID),
                    Domain = #{K => V || #{id := K, data := V} <- Objects},
                    {ok, #domain_conf_v2_Snapshot{
                        version = Version,
                        domain = Domain,
                        created_at = dmt_mapper:datetime_to_binary(CreatedAt),
                        changed_by = Author
                    }};
                {error, Reason} ->
                    {error, Reason}
            end;
        {ok, false} ->
            {error, version_not_found}
    end.

-spec get_related_graph(dmsl_domain_conf_v2_thrift:'RelatedGraphRequest'()) ->
    {ok, dmsl_domain_conf_v2_thrift:'RelatedGraph'()}
    | {error, object_not_found | version_not_found | term()}.
get_related_graph(Request) ->
    #domain_conf_v2_RelatedGraphRequest{
        ref = ObjectRef,
        version = Version,
        type = Type,
        include_inbound = IncludeInbound,
        include_outbound = IncludeOutbound,
        depth = Depth
    } = Request,

    maybe
        Worker = default_pool,
        {ok, ResolvedVersion} ?= resolve_version_reference(Worker, Version),
        ok ?= validate_object_exists(Worker, ObjectRef, ResolvedVersion),
        % Use SQL-based graph traversal for better performance
        ObjectRefString = dmt_mapper:ref_to_string(ObjectRef),
        {ok, {NodeMaps, EdgeMaps}} ?=
            dmt_database:get_related_graph(
                Worker,
                ObjectRefString,
                ResolvedVersion,
                Depth,
                IncludeInbound,
                IncludeOutbound,
                Type
            ),
        % Convert to Thrift structures
        {ok, NodesWithAuthors} = add_created_by_to_objects(Worker, NodeMaps),
        NodesResult = [
            #domain_conf_v2_LimitedVersionedObject{
                info = marshall_to_object_info(Node),
                ref = maps:get(id, Node),
                name = dmt_domain:maybe_get_domain_object_data_field(name, maps:get(data, Node)),
                description = dmt_domain:maybe_get_domain_object_data_field(
                    description, maps:get(data, Node)
                )
            }
         || Node <- NodesWithAuthors
        ],
        EdgesResult = [
            #domain_conf_v2_ReferenceEdge{
                source = maps:get(source_ref, Edge),
                target = maps:get(target_ref, Edge)
            }
         || Edge <- EdgeMaps
        ],
        Result = #domain_conf_v2_RelatedGraph{
            nodes = ordsets:from_list(NodesResult),
            edges = ordsets:from_list(EdgesResult)
        },
        {ok, Result}
    else
        {error, object_not_found} ->
            {error, object_not_found};
        {error, version_not_found} ->
            {error, version_not_found};
        {error, Reason} ->
            {error, Reason}
    end.

-spec sort_objects_by_ids([dmt_object:object()], [object_ref()]) -> [dmt_object:object()].
sort_objects_by_ids(Objects, IDs) ->
    % Create a map of ID -> Object for easier lookup
    ObjectsMap = maps:from_list([{maps:get(id, Obj), Obj} || Obj <- Objects]),

    % Use list comprehension to order objects according to input IDs
    % Skip IDs that don't have corresponding objects
    [
        maps:get(ID, ObjectsMap, undefined)
     || ID <- IDs,
        maps:is_key(ID, ObjectsMap)
    ].

-spec get_object_history(object_ref(), dmsl_domain_conf_v2_thrift:'RequestParams'()) ->
    {ok, dmsl_domain_conf_v2_thrift:'ObjectVersionsResponse'()}
    | {error, not_found | term()}.
get_object_history(ObjectRef, RequestParams) ->
    #domain_conf_v2_RequestParams{
        limit = Limit,
        continuation_token = Offset0
    } = RequestParams,
    Offset1 = maybe_from_string(Offset0, 0),
    maybe
        StringRef = dmt_mapper:ref_to_string(ObjectRef),
        {ok, Objects0, NewOffset} ?=
            dmt_database:get_object_history(default_pool, StringRef, Limit, Offset1),
        {ok, Objects1} = add_created_by_to_objects(default_pool, Objects0),
        Result = #domain_conf_v2_ObjectVersionsResponse{
            result = [
                #domain_conf_v2_LimitedVersionedObject{
                    info = marshall_to_object_info(Object),
                    ref = maps:get(id, Object),
                    name = dmt_domain:maybe_get_domain_object_data_field(name, Data),
                    description = dmt_domain:maybe_get_domain_object_data_field(description, Data)
                }
             || #{data := Data} = Object <- Objects1
            ],
            total_count = length(Objects1),
            continuation_token = maybe_to_string(NewOffset, undefined)
        },
        {ok, Result}
    else
        {error, not_found} ->
            {error, not_found};
        {error, Reason} ->
            {error, Reason}
    end.

% Done this way to keep hierarchy of calls
-spec get_latest_version() -> {ok, dmt_object:version()} | {error, term()}.
get_latest_version() ->
    dmt_database:get_latest_version(default_pool).

-spec get_all_objects_history(dmsl_domain_conf_v2_thrift:'RequestParams'()) ->
    {ok, dmsl_domain_conf_v2_thrift:'ObjectVersionsResponse'()}
    | {error, term()}.
get_all_objects_history(Request) ->
    #domain_conf_v2_RequestParams{
        limit = Limit,
        continuation_token = Offset0
    } = Request,
    Offset1 = maybe_from_string(Offset0, 0),
    maybe
        {ok, Objects0, NewOffset} ?=
            dmt_database:get_all_objects_history(default_pool, Limit, Offset1),
        {ok, Objects1} ?= add_created_by_to_objects(default_pool, Objects0),
        Result = #domain_conf_v2_ObjectVersionsResponse{
            result = [
                #domain_conf_v2_LimitedVersionedObject{
                    info = marshall_to_object_info(Object),
                    ref = maps:get(id, Object),
                    name = dmt_domain:maybe_get_domain_object_data_field(name, Data),
                    description = dmt_domain:maybe_get_domain_object_data_field(description, Data)
                }
             || #{data := Data} = Object <- Objects1
            ],
            total_count = length(Objects1),
            continuation_token = maybe_to_string(NewOffset, undefined)
        },
        {ok, Result}
    else
        {error, Reason} ->
            {error, Reason}
    end.

-spec maybe_to_string(term() | undefined, Default) -> binary() | Default when Default :: term().
maybe_to_string(undefined, Default) -> Default;
maybe_to_string(Value, _) -> dmt_mapper:to_string(Value).

-spec maybe_from_string(binary() | string() | undefined, Default) -> term() | Default when
    Default :: term().
maybe_from_string(undefined, Default) -> Default;
maybe_from_string(Value, _) -> dmt_mapper:from_string(Value).

-spec marshall_to_object_info(dmt_object:enriched_object() | node_map()) ->
    dmsl_domain_conf_v2_thrift:'VersionedObjectInfo'().
marshall_to_object_info(Object) ->
    #domain_conf_v2_VersionedObjectInfo{
        version = maps:get(version, Object),
        changed_at = maps:get(created_at, Object),
        changed_by = maps:get(created_by, Object)
    }.

-spec search_objects(dmsl_domain_conf_v2_thrift:'SearchRequestParams'()) ->
    {ok, dmsl_domain_conf_v2_thrift:'SearchResponse'()}
    | {error, object_type_not_found | term()}.
search_objects(Request) ->
    #domain_conf_v2_SearchRequestParams{
        query = Query,
        version = Version,
        limit = Limit,
        type = Type,
        continuation_token = ContinuationToken
    } = Request,

    maybe
        ok ?= maybe_check_entity_type_exists(Type),
        Version2 = get_version(default_pool, Version),
        {ok, {Objects0, NewOffset}} = dmt_database:search_objects(
            default_pool,
            Query,
            Version2,
            Type,
            Limit,
            maybe_from_string(ContinuationToken, 0)
        ),
        Objects1 = filter_search_results(Objects0),
        {ok, Objects2} = add_created_by_to_objects(default_pool, Objects1),
        Result = #domain_conf_v2_SearchResponse{
            result = [
                #domain_conf_v2_LimitedVersionedObject{
                    info = marshall_to_object_info(Object),
                    ref = maps:get(id, Object),
                    name = dmt_domain:maybe_get_domain_object_data_field(name, Data),
                    description = dmt_domain:maybe_get_domain_object_data_field(description, Data)
                }
             || #{data := Data} = Object <- Objects2
            ],
            total_count = length(Objects2),
            continuation_token = maybe_to_string(NewOffset, undefined)
        },
        {ok, Result}
    else
        {error, object_type_not_found} ->
            {error, object_type_not_found};
        {error, Reason} ->
            {error, Reason}
    end.

-spec search_full_objects(dmsl_domain_conf_v2_thrift:'SearchRequestParams'()) ->
    {ok, dmsl_domain_conf_v2_thrift:'SearchFullResponse'()}
    | {error, object_type_not_found | term()}.
search_full_objects(Request) ->
    #domain_conf_v2_SearchRequestParams{
        query = Query,
        version = Version,
        limit = Limit,
        type = Type,
        continuation_token = ContinuationToken
    } = Request,

    maybe
        ok ?= maybe_check_entity_type_exists(Type),
        Version2 = get_version(default_pool, Version),
        {ok, {Objects0, NewOffset}} = dmt_database:search_objects(
            default_pool,
            Query,
            Version2,
            Type,
            Limit,
            maybe_from_string(ContinuationToken, 0)
        ),
        Objects1 = filter_search_results(Objects0),
        {ok, Objects2} = add_created_by_to_objects(default_pool, Objects1),
        Result = #domain_conf_v2_SearchFullResponse{
            result = [
                #domain_conf_v2_VersionedObject{
                    info = marshall_to_object_info(Object),
                    object = Data
                }
             || #{data := Data} = Object <- Objects2
            ],
            total_count = length(Objects2),
            continuation_token = maybe_to_string(NewOffset, undefined)
        },
        {ok, Result}
    else
        {error, object_type_not_found} ->
            {error, object_type_not_found};
        {error, Reason} ->
            {error, Reason}
    end.

%% NOTE: the input is any map carrying at least `id` (a Reference) and `data`
%% (a DomainObject), so we type it loosely — search-result rows from the DB
%% don't always carry the full `object()` shape (e.g. no `is_active`).
-spec filter_search_results([map()]) -> [map()].
filter_search_results(Objects) ->
    lists:filter(
        fun(Object) ->
            ID = maps:get(id, Object),
            Data = maps:get(data, Object),
            case
                {
                    dmt_thrift_validator:validate_reference(ID),
                    dmt_thrift_validator:validate_domain_object(Data)
                }
            of
                {ok, ok} ->
                    true;
                {ErrorID, ErrorData} ->
                    logger:error("Search validation error ID ~p ~p", [ID, ErrorID]),
                    logger:error("Search validation error Data ~p ~p", [Data, ErrorData]),
                    false
            end
        end,
        Objects
    ).

-spec maybe_check_entity_type_exists(dmt_database:entity_type() | undefined) ->
    ok | {error, object_type_not_found}.
maybe_check_entity_type_exists(undefined) -> ok;
maybe_check_entity_type_exists(Type) -> dmt_database:check_entity_type_exists(default_pool, Type).

-spec commit_operations(dmt_database:worker(), [operation()], dmt_object:version(), dmt_object:version()) ->
    {relations_changes(), [final_operation()], [domain_object()], [object_ref()]}.
commit_operations(Worker, Operations, TargetVersion, NewVersion) ->
    {_, _, _, RelationsChanges, FinalOperations, NewObjects, RemovedObjectsReferences} = lists:foldl(
        fun commit_operation/2,
        {Worker, TargetVersion, NewVersion, #{}, [], [], []},
        Operations
    ),
    {RelationsChanges, FinalOperations, NewObjects, RemovedObjectsReferences}.

-spec commit_operation(operation(), commit_acc()) -> commit_acc() | no_return().
commit_operation(
    {insert, #domain_conf_v2_InsertOp{object = Object, force_ref = ForceRef}},
    {Worker, TargetVersion, NewVersion, RelationsChanges, FinalOperations, NewObjects, RemovedObjectsReferences}
) ->
    {Type, _} = Object,
    References = dmt_object_reference:refless_object_references(Object),
    Ref = get_insert_object_id(Worker, ForceRef, Type, Object),
    Data1 = give_data_id(Object, Ref),
    Ref = insert_object(Worker, Type, Ref, NewVersion, Data1),
    FinalOperation = {insert, #domain_conf_v2_FinalInsertOp{object = Data1}},

    {
        Worker,
        TargetVersion,
        NewVersion,
        RelationsChanges#{Ref => References},
        [FinalOperation | FinalOperations],
        [Data1 | NewObjects],
        RemovedObjectsReferences
    };
commit_operation(
    {update, #domain_conf_v2_UpdateOp{object = Object}} = Operation,
    {Worker, TargetVersion, NewVersion, RelationsChanges, FinalOperations, NewObjects, RemovedObjectsReferences}
) ->
    {ok, {Type, _ID} = Ref} = get_object_ref(Object),

    ok = validate_latest_version(Worker, TargetVersion, Ref),

    References = dmt_object_reference:domain_object_references(Object),
    ok = update_object(Worker, Type, Ref, true, Object, NewVersion),
    {
        Worker,
        TargetVersion,
        NewVersion,
        RelationsChanges#{Ref => References},
        [Operation | FinalOperations],
        NewObjects,
        RemovedObjectsReferences
    };
commit_operation(
    {remove, #domain_conf_v2_RemoveOp{ref = Ref}} = Operation,
    {Worker, TargetVersion, NewVersion, RelationsChanges, FinalOperations, NewObjects, RemovedObjectsReferences}
) ->
    ok = validate_latest_version(Worker, TargetVersion, Ref),
    %% Validation of inbound references is deferred to post-relations stage
    %% to allow removing referencing and referenced entities in the same commit

    {Type, _} = Ref,
    Object =
        case get_target_object(Worker, Ref, TargetVersion) of
            {ok, #{data := Data}} ->
                Data;
            {error, version_not_found} ->
                throw({error, version_not_found});
            {error, {object_not_found, _} = Conflict} ->
                throw({error, {operation_error, {conflict, Conflict}}})
        end,
    ok = update_object(Worker, Type, Ref, false, Object, NewVersion),
    {
        Worker,
        TargetVersion,
        NewVersion,
        RelationsChanges#{Ref => []},
        [Operation | FinalOperations],
        NewObjects,
        [Ref | RemovedObjectsReferences]
    }.

-spec insert_relation(dmt_database:worker(), object_ref(), object_ref(), dmt_object:version(), boolean()) ->
    ok | no_return().
insert_relation(Worker, OriginRef, Reference, NewVersion, IsActive) ->
    OriginRef1 = dmt_mapper:ref_to_string(OriginRef),
    Reference1 = dmt_mapper:ref_to_string(Reference),
    case dmt_database:insert_relations(Worker, OriginRef1, Reference1, NewVersion, IsActive) of
        ok ->
            ok;
        {error, {source_entity_not_found, EntityId}} ->
            throw({error, {invalid, {objects_not_exist, [{OriginRef, [EntityId]}]}}});
        {error, {target_entity_not_found, EntityId}} ->
            throw({error, {invalid, {objects_not_exist, [{EntityId, [OriginRef]}]}}});
        {error, {duplicate_relation, _}} ->
            % Duplicate relations are acceptable, continue
            ok;
        {error, Reason} ->
            throw({error, Reason})
    end.

-spec commit_relations_changes(dmt_database:worker(), dmt_object:version(), relations_changes()) -> ok | no_return().
commit_relations_changes(Worker, NewVersion, RelationsChanges) ->
    maps:foreach(
        fun(OriginRef, References) ->
            OriginRef1 = dmt_mapper:ref_to_string(OriginRef),
            {ok, ExistingReferences} = dmt_database:get_references_to(Worker, OriginRef1, NewVersion),

            ReferencesSet = ordsets:from_list(References),
            ExistingReferencesSet = ordsets:from_list(ExistingReferences),

            NewReferencesSet = ordsets:subtract(ReferencesSet, ExistingReferencesSet),
            RemovedReferencesSet = ordsets:subtract(ExistingReferencesSet, ReferencesSet),

            % Insert new relations
            ok = lists:foreach(
                fun(NewReference) ->
                    insert_relation(Worker, OriginRef, NewReference, NewVersion, true)
                end,
                ordsets:to_list(NewReferencesSet)
            ),

            % Insert removed relations
            ok = lists:foreach(
                fun(RemovedReference) ->
                    insert_relation(Worker, OriginRef, RemovedReference, NewVersion, false)
                end,
                ordsets:to_list(RemovedReferencesSet)
            )
        end,
        RelationsChanges
    ).

-spec commit(dmt_object:version(), [operation()], dmt_author:author_id()) ->
    {ok, dmt_object:version(), [domain_object()]}
    | {error, commit_error()}.
commit(Version, Operations, AuthorID) ->
    Result = epg_pool:transaction(
        default_pool,
        fun(Worker) ->
            try
                ok = take_commit_lock(Worker),
                ok = validate_author_exists(Worker, AuthorID),
                NewVersion = get_new_version(Worker, AuthorID),
                {RelationsChanges, FinalOperations, NewObjects, RemovedObjectsReferences} =
                    commit_operations(Worker, Operations, Version, NewVersion),
                ok = commit_relations_changes(Worker, NewVersion, RelationsChanges),
                ok = validate_no_references_to_entities(
                    Worker, RemovedObjectsReferences, NewVersion
                ),
                ok = validate_no_reference_cycles(Worker, RelationsChanges, NewVersion),

                %% Publish Kafka event after successful transaction
                ok = publish_commit_event(NewVersion, FinalOperations, AuthorID),
                {ok, NewVersion, NewObjects}
            catch
                Class:ExceptionPattern:Stacktrace ->
                    logger:error(
                        "Class:ExceptionPattern:Stacktrace ~p:~p:~p~n",
                        [Class, ExceptionPattern, Stacktrace]
                    ),
                    erlang:raise(Class, ExceptionPattern, Stacktrace)
            end
        end
    ),
    %% NOTE: a failed commit raises out of the fun above, so that epgsql rolls the
    %% transaction back and none of its changes are kept; it then yields
    %% `{rollback, Reason}`. A domain error is thrown as `{error, _}`. Any other
    %% reason (e.g. a `{badmatch, _}` from an unforeseen runtime fault) is a bug and
    %% deliberately falls through to a `case_clause` here rather than being
    %% silently swallowed. A pool that has no connection yields `{error, _}`.
    case Result of
        {ok, ResVersion, NewObjects} ->
            {ok, ResVersion, NewObjects};
        {rollback, {error, Reason}} ->
            {error, normalize_commit_error(Reason)};
        {error, Reason} ->
            {error, normalize_commit_error(Reason)}
    end.

%% Commits are run one at a time: under READ COMMITTED two concurrent commits
%% cannot see each other's changes, so each could pass the reference checks
%% while together they break them, e.g. both halves of a reference cycle.
%% The lock is held until the transaction ends.
%%
%% Since one stuck commit now holds up all others, a commit waits for the lock
%% no longer than `commit_lock_timeout`, and Postgres ends a commit whose client
%% has gone quiet mid-transaction (e.g. the node is gone without closing its
%% connection) after `commit_idle_timeout`. Both apply to this transaction only.
-define(COMMIT_LOCK_KEY, 16#646d745f636f6d6d).
-define(DEFAULT_COMMIT_LOCK_TIMEOUT, timer:seconds(30)).
-define(DEFAULT_COMMIT_IDLE_TIMEOUT, timer:seconds(60)).

-spec commit_lock_key() -> integer().
commit_lock_key() ->
    ?COMMIT_LOCK_KEY.

-spec take_commit_lock(dmt_database:worker()) -> ok.
take_commit_lock(Worker) ->
    LockTimeout = application:get_env(dmt, commit_lock_timeout, ?DEFAULT_COMMIT_LOCK_TIMEOUT),
    IdleTimeout = application:get_env(dmt, commit_idle_timeout, ?DEFAULT_COMMIT_IDLE_TIMEOUT),
    ok = query_ok(
        Worker,
        "SELECT set_config('lock_timeout', $1, true), "
        "set_config('idle_in_transaction_session_timeout', $2, true)",
        [integer_to_binary(LockTimeout), integer_to_binary(IdleTimeout)]
    ),
    query_ok(Worker, "SELECT pg_advisory_xact_lock($1)", [?COMMIT_LOCK_KEY]).

-spec query_ok(dmt_database:worker(), string(), [term()]) -> ok.
query_ok(Worker, Query, Params) ->
    case epg_pool:query(Worker, Query, Params) of
        {ok, _Columns, _Rows} ->
            ok;
        {error, Reason} ->
            throw({error, Reason})
    end.

%% Map a raw thrown payload (see the `throw({error, _})` sites in this module)
%% to a `commit_error()`. Unrecognised payloads indicate a bug, so we fail
%% loudly rather than widen `commit_error()` back to an open `term()`.
-spec normalize_commit_error(term()) -> commit_error().
normalize_commit_error({error, error, _, conflict_detected, Msg, _}) when is_binary(Msg) ->
    %% epgsql surfaces a unique-constraint / serialization conflict as an
    %% `#error{}` record whose codename is `conflict_detected`.
    {conflict, Msg};
normalize_commit_error({error, error, _, lock_not_available, _, _}) ->
    %% Waited for a lock, normally the commit lock, longer than `commit_lock_timeout`.
    commit_lock_timeout;
normalize_commit_error({operation_error, {conflict, _}} = OpError) ->
    OpError;
normalize_commit_error({operation_error, {invalid, _}} = OpError) ->
    OpError;
normalize_commit_error({invalid, _} = Invalid) ->
    {operation_error, Invalid};
normalize_commit_error({object_update_too_old, {_Ref, _Version}} = TooOld) ->
    TooOld;
normalize_commit_error(author_not_found) ->
    author_not_found;
normalize_commit_error(version_not_found) ->
    version_not_found;
normalize_commit_error(Reason) when is_binary(Reason) ->
    Reason;
normalize_commit_error({error, _Severity, _Code, _Codename, _Msg, _Extra} = DbError) ->
    DbError;
normalize_commit_error(Other) ->
    erlang:error({unexpected_commit_error, Other}).

-spec validate_no_references_to_entities(dmt_database:worker(), [object_ref()], dmt_object:version()) ->
    ok | no_return().
validate_no_references_to_entities(Worker, RemovedObjectsReferences, Version) ->
    %% Ensure there are no inbound references to any removed objects at Version
    %% If any exist, validate_no_references_to_entity/3 will throw
    true = lists:all(
        fun(Ref) ->
            ok =:= validate_no_references_to_entity(Worker, Ref, Version)
        end,
        RemovedObjectsReferences
    ),
    ok.

-spec validate_no_references_to_entity(dmt_database:worker(), object_ref(), dmt_object:version()) -> ok | no_return().
validate_no_references_to_entity(Worker, Ref, Version) ->
    Ref1 = dmt_mapper:ref_to_string(Ref),
    _ = logger:debug("Validating no references to entity ~p at version ~p", [Ref, Version]),
    case dmt_database:get_referenced_by(Worker, Ref1, Version) of
        {ok, []} ->
            ok;
        {ok, ReferencedBy} when length(ReferencedBy) > 0 ->
            % TODO REPLACE WITH ERROR THAT INDICATES REMOVAL ATTEMPT
            throw({error, {invalid, {objects_not_exist, [{Ref, ReferencedBy}]}}})
    end.

-spec validate_no_reference_cycles(dmt_database:worker(), relations_changes(), dmt_object:version()) ->
    ok | no_return().
validate_no_reference_cycles(Worker, RelationsChanges, Version) ->
    Origins = [Ref || Ref := References <- RelationsChanges, References =/= []],
    case dmt_reference_cycles:find(Worker, Origins, Version) of
        {ok, []} ->
            ok;
        {ok, Cycles} ->
            throw({error, {invalid, {object_reference_cycles, Cycles}}});
        {error, Reason} ->
            throw({error, Reason})
    end.

-spec validate_latest_version(dmt_database:worker(), dmt_object:version(), object_ref()) -> ok | no_return().
validate_latest_version(Worker, TargetVersion, Ref) ->
    Ref0 = dmt_mapper:ref_to_string(Ref),
    case dmt_database:get_object_latest_version(Worker, Ref0) of
        {ok, MostRecentVersion} when MostRecentVersion > TargetVersion ->
            throw({error, {object_update_too_old, {Ref, MostRecentVersion}}});
        {ok, _MostRecentVersion} ->
            ok;
        {error, not_found} ->
            throw({error, {operation_error, {conflict, {object_not_found, Ref}}}});
        {error, Error} ->
            throw({error, Error})
    end.

-spec validate_author_exists(dmt_database:worker(), dmt_author:author_id()) -> ok | no_return().
validate_author_exists(Worker, AuthorID) ->
    case dmt_author_database:get(Worker, AuthorID) of
        {ok, _} ->
            ok;
        {error, author_not_found} ->
            throw({error, author_not_found})
    end.

-spec get_new_version(dmt_database:worker(), dmt_author:author_id()) -> dmt_object:version() | no_return().
get_new_version(Worker, AuthorID) ->
    case dmt_database:get_new_version(Worker, AuthorID) of
        {ok, NewVersion} ->
            NewVersion;
        {error, Reason} ->
            throw({error, Reason})
    end.

-spec insert_object(
    dmt_database:worker(), dmt_database:entity_type(), object_ref(), dmt_object:version(), domain_object()
) ->
    object_ref() | no_return().
insert_object(Worker, Type, ID0, Version, Data0) ->
    {ok, Data1, SearchVector} = object_to_serialized(Data0),
    ID1 = dmt_mapper:ref_to_string(ID0),
    case dmt_database:insert_object(Worker, ID1, Type, Version, Data1, SearchVector) of
        ok ->
            ID0;
        {error, Reason} ->
            logger:debug(
                "insert_object Type: ~p, ID: ~p, Version: ~p, Data: ~p, SearchVector: ~p",
                [Type, ID0, Version, Data1, SearchVector]
            ),
            throw({error, Reason})
    end.

-spec give_data_id(dmsl_domain_thrift:'ReflessDomainObject'() | {atom(), tuple()}, object_ref()) ->
    domain_object().
give_data_id({Tag, Data}, Ref) ->
    {struct, union, DomainObjects} = dmsl_domain_thrift:struct_info('DomainObject'),
    {value, {_, _, {_, _, {_, ObjectName}}, Tag, _}} = lists:search(
        fun({_, _, _, T, _}) ->
            case T of
                Tag ->
                    true;
                _ ->
                    false
            end
        end,
        DomainObjects
    ),
    RecordName = dmsl_domain_thrift:record_name(ObjectName),
    {_, _, [
        FirstField,
        SecondField
    ]} = dmsl_domain_thrift:struct_info(ObjectName),
    First = get_object_field(FirstField, Data, Ref),
    Second = get_object_field(SecondField, Data, Ref),
    {Tag, {RecordName, First, Second}}.

-spec get_object_field(tuple(), term(), object_ref()) -> term().
get_object_field({_, _, _, ref, _}, _Data, {_Type, Ref}) ->
    Ref;
get_object_field({_, _, _, data, _}, Data, _Ref) ->
    Data.

-spec object_to_serialized(domain_object()) -> {ok, JsonBinary :: binary(), SearchString :: binary()}.
object_to_serialized({Type, _} = Data0) ->
    Data1 = dmt_mapper:object_to_string(Data0),
    SearchVector = dmt_mapper:to_text_search_vector(atom_to_binary(Type), Data1),
    {ok, Data1, SearchVector}.

-spec update_object(
    dmt_database:worker(), dmt_database:entity_type(), object_ref(), boolean(), domain_object(), dmt_object:version()
) ->
    ok | no_return().
update_object(Worker, Type, ID0, IsActive, Data0, Version) ->
    {ok, Data1, SearchVector} = object_to_serialized(Data0),
    ID1 = dmt_mapper:ref_to_string(ID0),
    case
        dmt_database:update_object(
            Worker,
            ID1,
            Type,
            Version,
            Data1,
            SearchVector,
            IsActive
        )
    of
        ok ->
            ok;
        {error, Reason} ->
            throw({error, Reason})
    end.

-spec get_insert_object_id(
    dmt_database:worker(),
    object_ref() | undefined,
    dmt_database:entity_type(),
    dmsl_domain_thrift:'ReflessDomainObject'()
) ->
    object_ref() | no_return().
get_insert_object_id(Worker, undefined, Type, Object) ->
    %%  Check if sequence column exists in table
    %%  -- if it doesn't, then raise exception
    case get_unique_numerical_id(Worker, Type) of
        {ok, NewNumRef} ->
            % TODO need to do it without hardcode
            {Type, NewNumRef};
        {error, sequence_not_enabled} ->
            % Check if type is uuid
            try get_unique_uuid(Worker, Type) of
                {ok, NewUUIDRef} ->
                    {Type, NewUUIDRef}
            catch
                throw:{not_supported, Type} ->
                    throw({error, {operation_error, {conflict, {object_needs_reference, Object}}}})
            end
    end;
get_insert_object_id(Worker, Ref, _Type, _Object) ->
    Ref0 = dmt_mapper:ref_to_string(Ref),
    case dmt_database:check_if_object_id_active(Worker, Ref0) of
        {ok, true} ->
            throw({error, {operation_error, {conflict, {forced_id_exists, Ref}}}});
        {ok, false} ->
            Ref;
        {error, Reason} ->
            throw({error, Reason})
    end.

-spec get_unique_numerical_id(dmt_database:worker(), dmt_database:entity_type()) ->
    {ok, dmt_object_id:numerical_ref()}
    | {error, sequence_not_enabled}
    | no_return().
get_unique_numerical_id(Worker, Type) ->
    case dmt_database:get_next_sequence(Worker, Type) of
        {ok, NewID} ->
            NewRef = dmt_object_id:get_numerical_object_id(Type, NewID),
            NewRefString = dmt_mapper:ref_to_string({Type, NewRef}),
            case dmt_database:check_if_object_id_active(Worker, NewRefString) of
                {ok, true} ->
                    get_unique_numerical_id(Worker, Type);
                {ok, false} ->
                    {ok, NewRef};
                {error, Reason} ->
                    throw({error, Reason})
            end;
        {error, sequence_not_enabled} ->
            {error, sequence_not_enabled};
        {error, Reason} ->
            throw({error, Reason})
    end.

-spec get_unique_uuid(dmt_database:worker(), dmt_database:entity_type()) ->
    {ok, dmt_object_id:uuid_ref()} | no_return().
get_unique_uuid(Worker, Type) ->
    NewUUID = uuid:uuid_to_string(uuid:get_v4_urandom(), binary_standard),
    NewID = dmt_object_id:get_uuid_object_id(Type, NewUUID),
    NewRefString = dmt_mapper:ref_to_string({Type, NewID}),
    case dmt_database:check_if_object_id_active(Worker, NewRefString) of
        {ok, true} ->
            get_unique_uuid(Worker, Type);
        {ok, false} ->
            {ok, NewID};
        {error, Reason} ->
            throw({error, Reason})
    end.

-spec get_target_object(dmt_database:worker(), object_ref(), dmt_object:version()) ->
    {ok, dmt_object:enriched_object()} | {error, {object_not_found, object_ref()} | version_not_found | term()}.
get_target_object(Worker, Ref, Version) ->
    Ref0 = dmt_mapper:ref_to_string(Ref),
    case dmt_database:check_version_exists(Worker, Version) of
        {ok, true} ->
            case dmt_database:get_object(Worker, Ref0, Version) of
                {ok, Object} ->
                    add_created_by_to_object(Worker, Object);
                {error, not_found} ->
                    {error, {object_not_found, Ref}}
            end;
        {ok, false} ->
            {error, version_not_found}
    end.

-spec add_created_by_to_objects(dmt_database:worker(), [dmt_object:object() | node_map()]) ->
    {ok, [dmt_object:enriched_object() | node_map()]}.
add_created_by_to_objects(Worker, Objects) ->
    Versions = lists:uniq([Version || #{version := Version} <- Objects]),
    AuthorsOfVersions =
        #{
            Version => Author
         || Version <- Versions,
            {ok, AuthorID} <- [dmt_database:get_version_creator(Worker, Version)],
            {ok, Author} <- [dmt_author:get(AuthorID)]
        },
    EnrichedObjects = [
        Object#{
            created_by => maps:get(Version, AuthorsOfVersions, undefined)
        }
     || #{version := Version} = Object <- Objects
    ],
    {ok, EnrichedObjects}.

-spec add_created_by_to_object(dmt_database:worker(), dmt_object:object()) -> {ok, dmt_object:enriched_object()}.
add_created_by_to_object(Worker, Object) ->
    #{version := Version} = Object,
    {ok, AuthorID} = dmt_database:get_version_creator(Worker, Version),
    {ok, Author} = dmt_author:get(AuthorID),
    {ok, Object#{created_by => Author}}.

-spec get_latest_target_object(dmt_database:worker(), object_ref()) ->
    {ok, dmt_object:enriched_object()} | {error, {object_not_found, object_ref()}}.
get_latest_target_object(Worker, Ref) ->
    Ref0 = dmt_mapper:ref_to_string(Ref),

    case dmt_database:get_latest_object(Worker, Ref0) of
        {ok, LatestObject} ->
            add_created_by_to_object(Worker, LatestObject);
        {error, not_found} ->
            {error, {object_not_found, Ref}}
    end.

-spec get_version(dmt_database:worker(), dmt_object:version() | undefined) -> dmt_object:version().
get_version(Worker, undefined) ->
    {ok, LatestVersion} = dmt_database:get_latest_version(Worker),
    LatestVersion;
get_version(_Worker, Version) ->
    Version.

-spec get_object_ref(domain_object()) -> {ok, object_ref()}.
get_object_ref({Type, {_Object, ID, _Data}}) ->
    {ok, {Type, ID}}.

-spec publish_commit_event(dmt_object:version(), [final_operation()], dmt_author:author_id()) ->
    ok | {error, term()}.
publish_commit_event(Version, FinalOperations, AuthorID) ->
    try
        %% Get author information
        case dmt_author:get(AuthorID) of
            {ok, Author} ->
                %% Create HistoricalCommit record
                HistoricalCommit = #domain_conf_v2_HistoricalCommit{
                    version = Version,
                    ops = FinalOperations,
                    created_at = dmt_mapper:datetime_to_binary(
                        calendar:system_time_to_universal_time(
                            erlang:system_time(millisecond), millisecond
                        )
                    ),
                    changed_by = Author
                },

                %% Publish to Kafka
                case dmt_kafka_publisher:publish_commit_event(HistoricalCommit) of
                    ok ->
                        ok;
                    {error, Reason} ->
                        logger:error("Failed to publish commit event for version ~p: ~p", [
                            Version, Reason
                        ]),
                        {error, Reason}
                end;
            {error, Reason} ->
                logger:error("Failed to get author ~p for Kafka event: ~p", [AuthorID, Reason]),
                {error, Reason}
        end
    catch
        Class:Error:Stacktrace ->
            logger:error("Exception in publish_commit_event: ~p:~p~n~p", [Class, Error, Stacktrace]),
            {error, {exception, {Class, Error, Stacktrace}}}
    end.

%% Helper functions for get_related_graph

-spec resolve_version_reference(dmt_database:worker(), dmt_object:version() | undefined) ->
    {ok, dmt_object:version()} | {error, version_not_found | term()}.
resolve_version_reference(Worker, undefined) ->
    case dmt_database:get_latest_version(Worker) of
        {ok, LatestVersion} -> {ok, LatestVersion};
        {error, Reason} -> {error, Reason}
    end;
resolve_version_reference(Worker, Version) ->
    case dmt_database:check_version_exists(Worker, Version) of
        {ok, true} -> {ok, Version};
        {ok, false} -> {error, version_not_found}
    end.

-spec validate_object_exists(dmt_database:worker(), object_ref(), dmt_object:version()) ->
    ok | {error, object_not_found}.
validate_object_exists(Worker, ObjectRef, Version) ->
    ObjectRefString = dmt_mapper:ref_to_string(ObjectRef),
    case dmt_database:get_object(Worker, ObjectRefString, Version) of
        {ok, _Object} -> ok;
        {error, not_found} -> {error, object_not_found}
    end.

-spec get_multiple_related_graph(dmsl_domain_conf_v2_thrift:'MultipleRelatedGraphRequest'()) ->
    {ok, dmsl_domain_conf_v2_thrift:'RelatedGraph'()}
    | {error, object_not_found | version_not_found | term()}.
get_multiple_related_graph(Request) ->
    #domain_conf_v2_MultipleRelatedGraphRequest{
        refs = ObjectRefs,
        version = Version,
        type = Type,
        include_inbound = IncludeInbound,
        include_outbound = IncludeOutbound,
        depth = Depth
    } = Request,

    maybe
        Worker = default_pool,
        {ok, ResolvedVersion} ?= resolve_version_reference(Worker, Version),
        ok ?= validate_objects_exist(Worker, ObjectRefs, ResolvedVersion),
        {ok, {NodeMaps, EdgeMaps}} ?=
            dmt_database:get_multiple_related_graph(
                Worker,
                ObjectRefs,
                ResolvedVersion,
                Depth,
                IncludeInbound,
                IncludeOutbound,
                Type
            ),
        {ok, NodesWithAuthors} = add_created_by_to_objects(Worker, NodeMaps),
        NodesResult = [
            #domain_conf_v2_LimitedVersionedObject{
                info = marshall_to_object_info(Node),
                ref = maps:get(id, Node),
                name = dmt_domain:maybe_get_domain_object_data_field(name, maps:get(data, Node)),
                description = dmt_domain:maybe_get_domain_object_data_field(
                    description, maps:get(data, Node)
                )
            }
         || Node <- NodesWithAuthors
        ],
        EdgesResult = [
            #domain_conf_v2_ReferenceEdge{
                source = maps:get(source_ref, Edge),
                target = maps:get(target_ref, Edge)
            }
         || Edge <- EdgeMaps
        ],
        Result = #domain_conf_v2_RelatedGraph{
            nodes = ordsets:from_list(NodesResult),
            edges = ordsets:from_list(EdgesResult)
        },
        {ok, Result}
    else
        {error, object_not_found} ->
            {error, object_not_found};
        {error, version_not_found} ->
            {error, version_not_found};
        {error, Reason} ->
            {error, Reason}
    end.

-spec search_related_graph(dmsl_domain_conf_v2_thrift:'SearchRelatedGraphRequest'()) ->
    {ok, dmsl_domain_conf_v2_thrift:'RelatedGraph'()}
    | {error, object_type_not_found | version_not_found | term()}.
search_related_graph(Request) ->
    #domain_conf_v2_SearchRelatedGraphRequest{
        query = Query,
        searched_type = SearchedType,
        version = Version,
        returned_type = ReturnedType,
        include_inbound = IncludeInbound,
        include_outbound = IncludeOutbound,
        depth = Depth
    } = Request,

    maybe
        Worker = default_pool,
        {ok, ResolvedVersion} ?= resolve_version_reference(Worker, Version),
        ok ?= maybe_check_entity_type_exists(SearchedType),
        SearchedTypeBinary =
            case SearchedType of
                undefined -> undefined;
                _ when is_atom(SearchedType) -> atom_to_binary(SearchedType, utf8);
                _ -> SearchedType
            end,
        ReturnedTypeBinary =
            case ReturnedType of
                undefined -> undefined;
                _ when is_atom(ReturnedType) -> atom_to_binary(ReturnedType, utf8);
                _ -> ReturnedType
            end,
        {ok, {NodeMaps, EdgeMaps}} ?=
            dmt_database:search_related_graph(
                Worker,
                Query,
                SearchedTypeBinary,
                ResolvedVersion,
                Depth,
                IncludeInbound,
                IncludeOutbound,
                ReturnedTypeBinary
            ),
        {ok, NodesWithAuthors} = add_created_by_to_objects(Worker, NodeMaps),
        NodesResult = [
            #domain_conf_v2_LimitedVersionedObject{
                info = marshall_to_object_info(Node),
                ref = maps:get(id, Node),
                name = dmt_domain:maybe_get_domain_object_data_field(name, maps:get(data, Node)),
                description = dmt_domain:maybe_get_domain_object_data_field(
                    description, maps:get(data, Node)
                )
            }
         || Node <- NodesWithAuthors
        ],
        EdgesResult = [
            #domain_conf_v2_ReferenceEdge{
                source = maps:get(source_ref, Edge),
                target = maps:get(target_ref, Edge)
            }
         || Edge <- EdgeMaps
        ],
        Result = #domain_conf_v2_RelatedGraph{
            nodes = ordsets:from_list(NodesResult),
            edges = ordsets:from_list(EdgesResult)
        },
        {ok, Result}
    else
        {error, object_type_not_found} ->
            {error, object_type_not_found};
        {error, version_not_found} ->
            {error, version_not_found};
        {error, Reason} ->
            {error, Reason}
    end.

-spec validate_objects_exist(dmt_database:worker(), [object_ref()], dmt_object:version()) ->
    ok | {error, object_not_found}.
validate_objects_exist(Worker, ObjectRefs, Version) ->
    genlib_list:foldl_while(
        fun(ObjectRef, _Acc) ->
            case validate_object_exists(Worker, ObjectRef, Version) of
                ok -> {cont, ok};
                {error, object_not_found} -> {halt, {error, object_not_found}}
            end
        end,
        ok,
        ObjectRefs
    ).
