"""Bundle curation, for the admin group. Changes that give a topic its first
follower (publishing, unarchiving, adding a topic to a followed bundle) start
its first load, like a user's follow."""

from fastapi import APIRouter, Response, status

from trialradar.api.deps import AdminUser, Topics
from trialradar.api.schemas import (
    AdminBundleOut,
    BundleChangeOut,
    BundleCreate,
    BundlePatch,
    FollowOut,
    MeshId,
    Slug,
    follow_status,
)
from trialradar.clients.ports import BundleNotFound, BundleUpdate, FollowChange
from trialradar.topics.service import TopicService

router = APIRouter(prefix="/admin/bundles", tags=["admin"])


async def _changed(
    admin: AdminUser, topics: TopicService, slug: str, change: FollowChange, response: Response
) -> BundleChangeOut:
    bundle = await topics.bundle(admin.id, slug, include_unpublished=True)
    if bundle is None:  # deleted meanwhile; bundles are never deleted today
        raise BundleNotFound(slug)
    response.status_code = follow_status(change)
    return BundleChangeOut(
        bundle=AdminBundleOut.of(bundle, topics.policy.topic_max_studies),
        follows=FollowOut.of(change),
    )


@router.get("")
async def list_all_bundles(admin: AdminUser, topics: Topics) -> list[AdminBundleOut]:
    """Every bundle, also unpublished and archived ones."""
    found = await topics.bundles(admin.id, include_unpublished=True)
    return [AdminBundleOut.of(b, topics.policy.topic_max_studies) for b in found]


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_bundle(admin: AdminUser, topics: Topics, body: BundleCreate) -> AdminBundleOut:
    """A new, unpublished bundle without topics."""
    bundle = await topics.create_bundle(admin.id, body.slug, body.name, body.description)
    return AdminBundleOut.of(bundle, topics.policy.topic_max_studies)


@router.patch("/{slug}", responses={202: {"model": BundleChangeOut}})
async def update_bundle(
    admin: AdminUser, topics: Topics, slug: Slug, body: BundlePatch, response: Response
) -> BundleChangeOut:
    """Rename, publish, unpublish, archive or unarchive. 202 when this starts a
    first load; 409 when publishing an archived bundle."""
    update = BundleUpdate(
        name=body.name,
        description=body.description,
        published=body.published,
        archived=body.archived,
    )
    change = await topics.update_bundle(admin.id, slug, update)
    return await _changed(admin, topics, slug, change, response)


@router.put("/{slug}/topics/{mesh_id}", responses={202: {"model": BundleChangeOut}})
async def add_bundle_topic(
    admin: AdminUser, topics: Topics, slug: Slug, mesh_id: MeshId, response: Response
) -> BundleChangeOut:
    """Add a topic; 422 when it is too broad to follow."""
    change = await topics.add_bundle_topic(admin.id, slug, mesh_id)
    return await _changed(admin, topics, slug, change, response)


@router.delete("/{slug}/topics/{mesh_id}")
async def remove_bundle_topic(
    admin: AdminUser, topics: Topics, slug: Slug, mesh_id: MeshId, response: Response
) -> BundleChangeOut:
    change = await topics.remove_bundle_topic(admin.id, slug, mesh_id)
    return await _changed(admin, topics, slug, change, response)
