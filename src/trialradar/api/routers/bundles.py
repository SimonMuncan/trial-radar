"""Bundles: published groups of topics, and following them."""

from fastapi import APIRouter, Response

from trialradar.api.deps import AuthenticatedUser, Topics
from trialradar.api.schemas import BundleOut, FollowOut, Slug, follow_status
from trialradar.clients.ports import BundleNotFound

router = APIRouter(tags=["bundles"])


@router.get("/bundles")
async def list_bundles(user: AuthenticatedUser, topics: Topics) -> list[BundleOut]:
    found = await topics.bundles(user.id, include_unpublished=False)
    return [BundleOut.of(b, topics.policy.topic_max_studies) for b in found]


@router.get("/bundles/{slug}")
async def get_bundle(user: AuthenticatedUser, topics: Topics, slug: Slug) -> BundleOut:
    bundle = await topics.bundle(user.id, slug, include_unpublished=False)
    if bundle is None:
        raise BundleNotFound(slug)
    return BundleOut.of(bundle, topics.policy.topic_max_studies)


@router.put("/me/bundles/{slug}", status_code=200, responses={202: {"model": FollowOut}})
async def follow_bundle(
    user: AuthenticatedUser, topics: Topics, slug: Slug, response: Response
) -> FollowOut:
    """Follow a bundle's topics while it is published. 202 when this starts a
    first load of any of them."""
    change = await topics.follow_bundle(user.id, slug)
    response.status_code = follow_status(change)
    return FollowOut.of(change)


@router.delete("/me/bundles/{slug}")
async def unfollow_bundle(user: AuthenticatedUser, topics: Topics, slug: Slug) -> FollowOut:
    return FollowOut.of(await topics.unfollow_bundle(user.id, slug))
