"""Initial bundle data: the bundles a fresh database starts with.

Topics come from ClinicalTrials.gov (the weekly catalog run); bundles are named
groups of them, managed by admins through the API. `seed_bundles()` inserts a
preset only when its slug is missing and never touches an existing bundle, so an
admin's edit always wins and this file is not the place to change a live bundle.
"""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class TopicRef:
    """A condition MeSH descriptor, as ClinicalTrials.gov reports it."""

    mesh_id: str
    term: str


@dataclass(frozen=True, slots=True)
class BundlePreset:
    slug: str
    name: str
    description: str
    topics: tuple[TopicRef, ...]


RHEUMATOLOGY = BundlePreset(
    slug="rheumatology",
    name="Rheumatology",
    description="Inflammatory arthritis, connective tissue diseases, vasculitis and myositis.",
    topics=(
        TopicRef("D001172", "Arthritis, Rheumatoid"),
        TopicRef("D008180", "Lupus Erythematosus, Systemic"),
        TopicRef("D015535", "Arthritis, Psoriatic"),
        TopicRef("D000089183", "Axial Spondyloarthritis"),
        # Listed separately: not every study of it is tagged under axial spondyloarthritis.
        TopicRef("D013167", "Spondylitis, Ankylosing"),
        TopicRef("D006073", "Gout"),
        TopicRef("D012595", "Scleroderma, Systemic"),
        TopicRef("D012859", "Sjogren's Syndrome"),
        TopicRef("D014657", "Vasculitis"),
        TopicRef("D009220", "Myositis"),
    ),
)

PRESETS: tuple[BundlePreset, ...] = (RHEUMATOLOGY,)
