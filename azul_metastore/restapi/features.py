"""Routes for feature data queries."""

import pendulum
from azul_bedrock import exceptions_metastore
from azul_bedrock.exception_enums import ExceptionCodeEnum
from azul_bedrock.exceptions_bedrock import ApiException
from azul_bedrock.models_restapi import ApiAccessEnum
from azul_bedrock.models_restapi import features as bedr_features
from fastapi import APIRouter, Body, Depends, Query, Response
from starlette.status import HTTP_422_UNPROCESSABLE_CONTENT

from azul_metastore import context
from azul_metastore.encoders.annotation import InvalidAnnotation
from azul_metastore.query import annotation
from azul_metastore.query import plugin as plg
from azul_metastore.query.binary2 import binary_feature, binary_feature_pivot
from azul_metastore.restapi.quick import can_user_access_api_wrapper, qr
from azul_metastore.restapi.status import ensure_writable

router = APIRouter()


@router.post(
    "/v0/features/values/counts", response_model=qr.gr(dict[str, bedr_features.FeatureMulticountRet]), **qr.kw
)
def count_values_in_features(
    resp: Response,
    items: list[str] = Body([], embed=True),
    skip_count: bool = Query(False),
    author: str = Query(""),
    author_version: str = Query(""),
    ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureSearch)),
):
    """Count number of unique values for features."""
    ret = {}
    filters = (
        []
        + ([{"term": {"author.name": author}}] if author else [])
        + ([{"term": {"author.version": author_version}}] if author_version else [])
    )
    for result in binary_feature.count_values_in_features(ctx, items, skip_count=skip_count, filters=filters):
        ret[result.name] = result
    return qr.fr(ctx, ret, resp)


@router.post(
    "/v0/features/entities/counts", response_model=qr.gr(dict[str, bedr_features.FeatureMulticountRet]), **qr.kw
)
def count_binaries_in_features(
    resp: Response,
    items: list[str] = Body([], embed=True),
    skip_count: bool = Query(False),
    author: str = Query(""),
    author_version: str = Query(""),
    ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureSearch)),
):
    """Count number of unique entities for features."""
    ret = {}
    filters = (
        []
        + ([{"term": {"author.name": author}}] if author else [])
        + ([{"term": {"author.version": author_version}}] if author_version else [])
    )
    for result in binary_feature.count_binaries_with_feature_names(ctx, items, skip_count=skip_count, filters=filters):
        ret[result.name] = result
    return qr.fr(ctx, ret, resp)


@router.post(
    "/v0/features/values/entities/counts",
    response_model=qr.gr(dict[str, dict[str, bedr_features.ValueCountRet]]),
    **qr.kw,
)
def count_binaries_in_featurevalues(
    resp: Response,
    items: list[bedr_features.ValueCountItem] = Body([], embed=True),
    skip_count: bool = Query(False),
    author: str = Query(""),
    author_version: str = Query(""),
    ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureSearch)),
):
    """Count unique entities for multiple feature values."""
    ret = {}
    filters = (
        []
        + ([{"term": {"author.name": author}}] if author else [])
        + ([{"term": {"author.version": author_version}}] if author_version else [])
    )
    for result in binary_feature.count_binaries_with_feature_values(
        ctx, items, skip_count=skip_count, filters=filters
    ):
        ret.setdefault(result.name, {})[result.value] = result
    return qr.fr(ctx, ret, resp)


@router.post(
    "/v0/features/values/parts/entities/counts",
    response_model=qr.gr(dict[str, dict[str, bedr_features.ValuePartCountRet]]),
    **qr.kw,
)
def count_binaries_in_featurevalueparts(
    resp: Response,
    items: list[bedr_features.ValuePartCountItem] = Body([], embed=True),
    author: str = Query(""),
    author_version: str = Query(""),
    skip_count: bool = Query(False),
    ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureSearch)),
):
    """Count unique entities for multiple value parts."""
    ret = {}
    filters = (
        []
        + ([{"term": {"author.name": author}}] if author else [])
        + ([{"term": {"author.version": author_version}}] if author_version else [])
    )
    for result in binary_feature.count_binaries_with_part_values(ctx, items, skip_count=skip_count, filters=filters):
        ret.setdefault(result.value, {})[result.part] = result
    return qr.fr(ctx, ret, resp)


@router.get("/v0/features/all/tags", response_model=qr.gr(bedr_features.ReadFeatureValueTags), **qr.kw)
def get_all_feature_value_tags(
    resp: Response, ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureSearch))
):
    """Attach a tag to a specific feature value."""
    return qr.fr(ctx, annotation.read_all_feature_value_tags(ctx), resp)


@router.get("/v0/features/tags/{tag}", response_model=qr.gr(bedr_features.ReadFeatureTagValues), **qr.kw)
def get_feature_values_in_tag(
    resp: Response, tag: str, ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureSearch))
):
    """Attach a tag to a specific feature value."""
    return qr.fr(ctx, annotation.read_feature_values_for_tag(ctx, tag), resp)


@router.post("/v0/features/tags/{tag}", **qr.kw)
def create_feature_value_tag(
    resp: Response,
    tag: str,
    feature: str,
    value: str,
    security: str = Body(None, embed=True),
    ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureModifyTags)),
):
    """Attach a tag to a specific feature value."""
    ensure_writable(ctx)
    security = ctx.validate_user_security(security)

    tag_dict = dict(
        security=security,
        timestamp=pendulum.now().isoformat(),
        feature_name=feature,
        feature_value=value,
        tag=tag,
    )
    try:
        annotation.create_feature_value_tags(qr.writer, ctx.user_info.username, [tag_dict])
        qr.set_security_headers(ctx, resp)
    except InvalidAnnotation as e:
        e = exceptions_metastore.convert_exception_to_api_exception(
            base_exception=e, new_error_enum=ExceptionCodeEnum.MetastoreInvalidAnnotationForCreate, status_code=400
        )
        qr.set_security_headers(ctx, resp, ex=e)
        raise e from None


@router.delete("/v0/features/tags/{tag}", **qr.kw)
def delete_feature_value_tag(
    resp: Response,
    feature: str,
    value: str,
    tag: str,
    ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureModifyTags)),
):
    """Remove a tag from a specific feature value."""
    ensure_writable(ctx)
    try:
        annotation.delete_feature_value_tag(qr.writer, feature, value, tag)
        qr.set_security_headers(ctx, resp)
    except FileNotFoundError:
        e = ApiException(
            status_code=404, internal=ExceptionCodeEnum.MetastoreInvalidDeleteTag, parameters={"tag": tag}
        )
        qr.set_security_headers(ctx, resp, ex=e)
        raise e from None


@router.get("/v0/features", response_model=qr.gr(bedr_features.Features), **qr.kw)
def find_features(
    resp: Response,
    author: str = Query(""),
    author_version: str = Query(""),
    ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureSearch)),
):
    """Return features present in system."""
    filters = (
        []
        + ([{"term": {"author.name": author}}] if author else [])
        + ([{"term": {"author.version": author_version}}] if author_version else [])
    )
    # empty list of features is also a 200 but indicates no plugins yet registered in opensearch
    data = plg.find_features(ctx, filters=filters)
    return qr.fr(ctx, {"items": data}, resp)


@router.post("/v0/features/feature/{feature}", response_model=qr.gr(bedr_features.ReadFeatureValues), **qr.kw)
def find_values_in_feature(
    resp: Response,
    feature: str,
    term: str = Query("", description="Value must contain this term"),
    sort_asc: bool = Query(
        True,
        description="Sort results in ascending order.",
    ),
    case_insensitive: bool = Query(False, description="Term search should be case insensitive."),
    author: str = Query("", description="Name of plugin that produced this."),
    author_version: str = Query("", description="Version of plugin that produced this."),
    num_values: int = Query(500, description="Number of feature values to return per request"),
    after: str | None = Body(None, embed=True),
    ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureSearch)),
):
    """Return a set of values for the specified feature.

    Supports pagination through 'after' parameter from response. Final page may have 0 items.
    Return value for is_search_complete will return true if there are no more values for the feature.
    """
    filters = (
        []
        + ([{"term": {"author.name": author}}] if author else [])
        + ([{"term": {"author.version": author_version}}] if author_version else [])
    )
    data = binary_feature.find_feature_values(
        ctx,
        feature,
        term=term,
        sort_asc=sort_asc,
        case_insensitive=case_insensitive,
        filters=filters,
        num_values=num_values,
        after=after,
    )
    if not data:
        e = ApiException(
            status_code=404, internal=ExceptionCodeEnum.MetastoreNoFeatureValuesFound, parameters={"feature": feature}
        )
        qr.set_security_headers(ctx, resp, ex=e)
        raise e
    return qr.fr(ctx, data, resp)


@router.post("/v0/features/pivot", response_model=qr.gr(bedr_features.FeaturePivotResponse), **qr.kw)
def feature_pivot_search(
    resp: Response,
    feature_values: list[bedr_features.FeaturePivotRequest] = Body([], embed=True),
    ctx: context.Context = Depends(can_user_access_api_wrapper(ApiAccessEnum.FeatureSearch)),
):
    """Return all the common features for binaries that contain the provided features.

    Feature values attached to binaries with a count of 1 are ignored because they aren't 'common'
    Below the feats 3,4 and 5 are ignored because they have a count of 1.
    E.g
    Binary 1 has features (feat1: val1, feat2: val2, feat3: val3, feat5: val5)
    Binary 2 has features (feat1: val1, feat2: val2, feat4: val4, feat5: val99)
    Response to request for "feat1: val1" would be:
    (feat1: value: val1, count: 2, feat2: value: val2, count: 2)
    """
    if not feature_values:
        raise ApiException(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            ref="feature_values not valid",
            internal=ExceptionCodeEnum.MetastoreFeaturesInvalidPivotFeatures,
        )
    data = binary_feature_pivot.find_common_features_from_features(ctx, feature_values)
    return qr.fr(ctx, data, resp)
