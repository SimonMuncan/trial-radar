import re

from trialradar.bundles.presets import PRESETS


def test_slugs_are_unique_and_url_safe() -> None:
    slugs = [preset.slug for preset in PRESETS]

    assert len(slugs) == len(set(slugs))
    assert all(re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", slug) for slug in slugs)


def test_every_bundle_has_distinct_topics_with_mesh_descriptor_ids() -> None:
    for preset in PRESETS:
        ids = [topic.mesh_id for topic in preset.topics]
        assert ids, preset.slug
        assert len(ids) == len(set(ids)), preset.slug
        # MeSH descriptor ids: D + 6 digits, or D + 9 digits for newer ones.
        assert all(re.fullmatch(r"D(\d{6}|\d{9})", mesh_id) for mesh_id in ids), preset.slug


def test_every_topic_has_a_term_and_every_bundle_a_name() -> None:
    for preset in PRESETS:
        assert preset.name.strip() and preset.description.strip(), preset.slug
        assert all(topic.term.strip() == topic.term and topic.term for topic in preset.topics)
