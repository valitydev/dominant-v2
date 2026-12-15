-module(dmt_repository_handler).

-include_lib("damsel/include/dmsl_domain_conf_v2_thrift.hrl").

%% API
-export([handle_function/4]).

-spec handle_function(woody:func(), woody:args(), woody_context:ctx(), woody:options()) ->
    {ok, woody:result()} | no_return().
handle_function(Function, Args, WoodyContext0, Options) ->
    DefaultDeadline = woody_deadline:from_timeout(default_handling_timeout(Options)),
    WoodyContext = dmt_api_woody_utils:ensure_woody_deadline_set(WoodyContext0, DefaultDeadline),
    do_handle_function(Function, Args, WoodyContext, Options).

-spec do_handle_function(woody:func(), woody:args(), woody_context:ctx(), woody:options()) ->
    {ok, woody:result()} | no_return().
do_handle_function('Commit', {Version, Operations, AuthorID}, _Context, _Options) ->
    case dmt_repository:commit(Version, Operations, AuthorID) of
        {ok, NextVersion, NewObjects} ->
            {ok, #domain_conf_v2_CommitResponse{
                version = NextVersion,
                new_objects = ordsets:from_list(NewObjects)
            }};
        {error, {operation_error, Error}} ->
            woody_error:raise(business, handle_operation_error(Error));
        {error, version_not_found} ->
            woody_error:raise(business, #domain_conf_v2_VersionNotFound{});
        {error, {object_update_too_old, {_ChangedObjectId, LatestVersion}}} ->
            woody_error:raise(business, #domain_conf_v2_ObsoleteCommitVersion{
                latest_version = LatestVersion
            });
        {error, author_not_found} ->
            woody_error:raise(business, #domain_conf_v2_AuthorNotFound{});
        {error, commit_lock_timeout} ->
            %% Nothing was committed, so the commit is safe to retry
            woody_error:raise(system, {internal, resource_unavailable, <<"Timed out waiting for other commits">>})
    end;
do_handle_function('GetLatestVersion', _, _Context, _Options) ->
    %% Fetch the object based on VersionReference and Reference
    case dmt_repository:get_latest_version() of
        {ok, Version} ->
            {ok, Version};
        {error, Reason} ->
            woody_error:raise(system, {internal, Reason})
    end;
do_handle_function('GetAllObjectsHistory', {RequestParams}, _Context, _Options) ->
    case dmt_repository:get_all_objects_history(RequestParams) of
        {ok, Result} ->
            {ok, Result};
        {error, Reason} ->
            woody_error:raise(system, {internal, Reason})
    end;
do_handle_function('SearchObjects', {RequestParams}, _Context, _Options) ->
    case dmt_repository:search_objects(RequestParams) of
        {ok, Result} ->
            {ok, Result};
        {error, object_type_not_found} ->
            woody_error:raise(business, #domain_conf_v2_ObjectTypeNotFound{});
        {error, Reason} ->
            woody_error:raise(system, {internal, Reason})
    end;
do_handle_function('SearchFullObjects', {RequestParams}, _Context, _Options) ->
    case dmt_repository:search_full_objects(RequestParams) of
        {ok, Result} ->
            {ok, Result};
        {error, object_type_not_found} ->
            woody_error:raise(business, #domain_conf_v2_ObjectTypeNotFound{});
        {error, Reason} ->
            woody_error:raise(system, {internal, Reason})
    end;
do_handle_function('GetObjectHistory', {ObjectRef, RequestParams}, _Context, _Options) ->
    case dmt_repository:get_object_history(ObjectRef, RequestParams) of
        {ok, Result} ->
            {ok, Result};
        {error, not_found} ->
            woody_error:raise(business, #domain_conf_v2_ObjectNotFound{});
        {error, Reason} ->
            woody_error:raise(system, {internal, Reason})
    end;
do_handle_function('GetRelatedGraph', {RelatedGraphRequest}, _Context, _Options) ->
    case dmt_repository:get_related_graph(RelatedGraphRequest) of
        {ok, Result} ->
            {ok, Result};
        {error, object_not_found} ->
            woody_error:raise(business, #domain_conf_v2_ObjectNotFound{});
        {error, version_not_found} ->
            woody_error:raise(business, #domain_conf_v2_VersionNotFound{});
        {error, Reason} ->
            woody_error:raise(system, {internal, Reason})
    end;
do_handle_function('GetMultipleRelatedGraph', {MultipleRelatedGraphRequest}, _Context, _Options) ->
    case dmt_repository:get_multiple_related_graph(MultipleRelatedGraphRequest) of
        {ok, Result} ->
            {ok, Result};
        {error, object_not_found} ->
            woody_error:raise(business, #domain_conf_v2_ObjectNotFound{});
        {error, version_not_found} ->
            woody_error:raise(business, #domain_conf_v2_VersionNotFound{});
        {error, Reason} ->
            woody_error:raise(system, {internal, Reason})
    end;
do_handle_function('SearchRelatedGraph', {SearchRelatedGraphRequest}, _Context, _Options) ->
    case dmt_repository:search_related_graph(SearchRelatedGraphRequest) of
        {ok, Result} ->
            {ok, Result};
        {error, object_type_not_found} ->
            woody_error:raise(business, #domain_conf_v2_ObjectTypeNotFound{});
        {error, version_not_found} ->
            woody_error:raise(business, #domain_conf_v2_VersionNotFound{});
        {error, Reason} ->
            woody_error:raise(system, {internal, Reason})
    end.

-spec default_handling_timeout(woody:options()) -> timeout().
default_handling_timeout(#{default_handling_timeout := Timeout}) ->
    Timeout.

-spec handle_operation_error(dmt_domain:operation_error() | term()) ->
    dmsl_domain_conf_v2_thrift:'OperationConflict'()
    | dmsl_domain_conf_v2_thrift:'OperationInvalid'().
handle_operation_error({conflict, Conflict}) ->
    #domain_conf_v2_OperationConflict{
        conflict = handle_operation_conflict(Conflict)
    };
handle_operation_error({invalid, Invalid}) ->
    #domain_conf_v2_OperationInvalid{
        errors = handle_operation_invalid(Invalid)
    }.

-spec handle_operation_conflict(term()) -> dmsl_domain_conf_v2_thrift:'Conflict'().
handle_operation_conflict({object_already_exists, Ref}) ->
    {object_already_exists, #domain_conf_v2_ObjectAlreadyExistsConflict{object_ref = Ref}};
handle_operation_conflict({forced_id_exists, Ref}) ->
    {object_already_exists, #domain_conf_v2_ObjectAlreadyExistsConflict{object_ref = Ref}};
handle_operation_conflict({object_not_found, Ref}) ->
    {object_not_found, #domain_conf_v2_ObjectNotFoundConflict{object_ref = Ref}};
handle_operation_conflict({object_reference_mismatch, Ref}) ->
    {object_reference_mismatch, #domain_conf_v2_ObjectReferenceMismatchConflict{object_ref = Ref}};
handle_operation_conflict({object_needs_reference, Object}) ->
    {object_needs_reference, #domain_conf_v2_ObjectNeedsReference{object = Object}}.

-spec handle_operation_invalid(term()) -> [dmsl_domain_conf_v2_thrift:'OperationError'()].
handle_operation_invalid({objects_not_exist, Refs}) ->
    [
        {object_not_exists, #domain_conf_v2_NonexistantObject{
            object_ref = Ref,
            referenced_by = ReferencedBy
        }}
     || {Ref, ReferencedBy} <- Refs
    ];
handle_operation_invalid({object_reference_cycles, Cycles}) ->
    [
        {object_reference_cycle, #domain_conf_v2_ObjectReferenceCycle{cycle = Cycle}}
     || Cycle <- Cycles
    ].
