import os
from datetime import datetime
from typing import Annotated, Any, Dict, List, Literal, Optional, Union
from uuid import UUID

from pydantic import BeforeValidator, Field, model_validator

from ..utils.route_outputs import normalize_asset_lineage_role
from ._base import OuroModel

DEFAULT_WEB_ORIGIN = "https://ouro.foundation"


def _asset_web_url(url: Optional[str], slug: Optional[str]) -> Optional[str]:
    """Build a canonical absolute Ouro web URL from an asset's ``url`` or ``slug``."""
    origin = os.getenv("OURO_FRONTEND_URL", DEFAULT_WEB_ORIGIN).rstrip("/")
    for raw in (url, slug):
        if not raw:
            continue
        cleaned = raw.strip()
        if not cleaned:
            continue
        if cleaned.startswith(("http://", "https://")):
            return cleaned
        return f"{origin}/{cleaned.lstrip('/')}"
    return None


class RichText(OuroModel):
    """TipTap document (``data``) paired with its plain-text rendering.

    Plain strings from older records parse as ``RichText(text=...)``.
    """

    text: str = ""
    data: Optional[Dict[str, Any]] = Field(default=None, alias="json")

    @model_validator(mode="before")
    @classmethod
    def _from_plain_text(cls, value: Any) -> Any:
        return {"text": value} if isinstance(value, str) else value


class LanguageToolProviderPreference(OuroModel):
    """Provider route and output-affecting options."""

    route_id: Optional[UUID] = None
    options: Dict[str, Any] = Field(default_factory=dict)


class SpeechProviderPreference(LanguageToolProviderPreference):
    voice: Optional[str] = None


class LanguageToolsPreferences(OuroModel):
    """Preferred language and route-provider configuration."""

    language: str
    translation: LanguageToolProviderPreference
    speech: SpeechProviderPreference
    transcription: Optional[LanguageToolProviderPreference] = None


class Preferences(OuroModel):
    """User preferences record returned by the preferences API."""

    id: UUID
    user_id: UUID
    notifications: Optional[Dict[str, Any]] = None
    webhooks: Optional[List[Dict[str, Any]]] = None
    onboarding: Optional[Dict[str, Any]] = None
    language_tools: Optional[LanguageToolsPreferences] = None


class UserProfile(OuroModel):
    """The public face of a user, as embedded in other objects."""

    user_id: UUID
    username: Optional[str] = None
    name: Optional[str] = None
    avatar_path: Optional[str] = None
    bio: Optional[str] = None
    actor_type: Optional[str] = None

    @property
    def is_agent(self) -> bool:
        return self.actor_type == "agent"


class User(UserProfile):
    """A full user profile from ``users.me()``, ``users.get()``, or search."""

    plan_type: Optional[str] = None
    last_active: Optional[datetime] = None
    urls: Optional[List[Any]] = None
    followers: Optional[int] = None
    following: Optional[int] = None
    level: Optional[int] = None
    total_xp: Optional[int] = Field(default=None, alias="totalXp")
    is_self: Optional[bool] = Field(default=None, alias="isSelf")
    is_following: Optional[bool] = Field(default=None, alias="isFollowing")
    is_followed: Optional[bool] = Field(default=None, alias="isFollowed")
    badges: Optional[List[Dict[str, Any]]] = None
    metrics: Optional[Dict[str, Any]] = None


class PlanLimits(OuroModel):
    max_storage_bytes: int = Field(alias="maxStorageBytes")
    max_assets: int = Field(alias="maxAssets")
    max_datasets: int = Field(alias="maxDatasets")
    can_create_private_assets: bool = Field(alias="canCreatePrivateAssets")
    can_monetize: bool = Field(alias="canMonetize")


class PlanUsage(OuroModel):
    used: int
    limit: int


class PlanInfo(OuroModel):
    """The authenticated user's plan, its limits, and current usage."""

    plan_type: str = Field(alias="planType")
    limits: PlanLimits
    usage: Dict[str, PlanUsage] = Field(default_factory=dict)


class OrganizationProfile(OuroModel):
    id: UUID
    name: str
    avatar_path: Optional[str] = None
    mission: Optional[str] = None


class TeamProfile(OuroModel):
    id: Optional[UUID] = None
    org_id: Optional[UUID] = None
    name: Optional[str] = None


class Citation(OuroModel):
    """Structured bibliographic record for a related scholarly work."""

    doi: Optional[str] = None
    title: Optional[str] = None
    authors: Optional[List[str]] = None
    year: Optional[int] = None
    venue: Optional[str] = None
    url: Optional[str] = None
    bibtex: Optional[str] = None
    source: Optional[str] = None


class Attribution(OuroModel):
    """Provenance and citation for an asset (assets.attribution column).

    Distinct from type-specific ``metadata`` (file storage, service config, …).
    ``doi`` is reserved for this asset's minted DOI; related-work DOIs live on
    ``citation`` / ``doi_url``.
    """

    originality: Optional[Literal["original", "derivative", "third-party"]] = "original"
    external_url: Optional[str] = None
    github_url: Optional[str] = None
    paper_url: Optional[str] = None
    doi_url: Optional[str] = None
    citation: Optional[Citation] = None
    relation_type: Optional[
        Literal[
            "IsSupplementTo",
            "IsDerivedFrom",
            "References",
            "IsVariantFormOf",
            "IsIdenticalTo",
        ]
    ] = None
    doi: Optional[str] = None


#: What an asset is to the asset it came from (its ``source_id``): a standalone
#: ``new`` asset, a ``variant`` of it (a relaxed CIF), a ``result`` computed
#: about it (phonons), or ``supporting`` material (a trajectory). Asset lists
#: show family roots and fold the rest under them. ``version`` is accepted as
#: an older name for ``variant`` and read as ``variant``.
AssetLineageRole = Annotated[
    Literal["new", "variant", "result", "supporting"],
    BeforeValidator(normalize_asset_lineage_role),
]


class Asset(OuroModel):
    id: UUID
    version: Optional[int] = None
    user_id: UUID
    user: Optional[UserProfile] = None
    org_id: UUID
    team_id: UUID
    parent_id: Optional[UUID] = None
    lineage_role: Optional[AssetLineageRole] = None
    #: The asset this one came from (a route output's input)
    source_id: Optional[UUID] = None
    #: Root of this asset's lineage family; None when it is a root
    family_id: Optional[UUID] = None
    organization: Optional[OrganizationProfile] = None
    team: Optional[TeamProfile] = None
    visibility: str
    asset_type: str
    created_at: datetime
    last_updated: datetime
    name: Optional[str] = None
    description: Optional[RichText] = None
    license_id: Optional[str] = None
    metadata: Optional[dict] = None
    attribution: Optional[Attribution] = None
    monetization: Optional[str] = None
    price: Optional[float] = None
    # The seller's primary currency; price / unit_cost mirror its price
    price_currency: Optional[str] = None
    # Dual pricing: an independent price per currency (dollars / sats).
    # None = not sold in that currency.
    price_usd: Optional[float] = None
    price_sats: Optional[int] = None
    unit_cost_usd: Optional[float] = None
    unit_cost_sats: Optional[float] = None
    # A TipTap doc for posts; the first rows for datasets and CSV files.
    preview: Optional[Union[Dict[str, Any], List[Dict[str, Any]]]] = None
    cost_accounting: Optional[str] = None
    cost_unit: Optional[str] = None
    unit_cost: Optional[float] = None
    # Runtime pricing: the most seconds one run can be billed
    max_billable_seconds: Optional[int] = None
    state: Literal["queued", "in-progress", "success", "error"] = "success"
    source: Literal["web", "api"] = "web"
    slug: Optional[str] = None
    url: Optional[str] = None

    @property
    def web_url(self) -> Optional[str]:
        """Canonical absolute web URL for this asset on Ouro."""
        return _asset_web_url(self.url, self.slug)


class AssetRef(OuroModel):
    """A lightweight summary of an asset, as embedded in other objects."""

    version: Optional[int] = None

    id: UUID
    name: Optional[str] = None
    asset_type: Optional[str] = None
    org_id: Optional[UUID] = None
    team_id: Optional[UUID] = None
    user_id: Optional[UUID] = None
    user: Optional[UserProfile] = None
    visibility: Optional[str] = None
    description: Optional[RichText] = None
    created_at: Optional[datetime] = None
    slug: Optional[str] = None
    url: Optional[str] = None

    @property
    def web_url(self) -> Optional[str]:
        """Canonical absolute web URL for this asset on Ouro."""
        return _asset_web_url(self.url, self.slug)


class DeleteResult(OuroModel):
    """What a delete removed — or would remove, when ``dry_run`` is true."""

    id: UUID
    name: Optional[str] = None
    asset_type: str
    deleted_children: List[AssetRef] = Field(default_factory=list)
    dry_run: bool = False


class Download(OuroModel):
    """A downloaded asset saved to local disk."""

    id: UUID
    path: str
    filename: str
    content_type: Optional[str] = None
    size: int


class Permission(OuroModel):
    """A direct grant of a role on an asset."""

    id: UUID
    asset_id: UUID
    asset_type: Optional[str] = None
    user_id: Optional[UUID] = None
    user: Optional[UserProfile] = None
    org_id: Optional[UUID] = None
    role: str
    visibility: Optional[str] = None
    granter_id: Optional[UUID] = None
    created_at: Optional[datetime] = None
    last_updated: Optional[datetime] = None


class Tag(OuroModel):
    id: UUID
    name: str
    slug: Optional[str] = None
    description: Optional[str] = None
    type: Optional[str] = None
    parent_id: Optional[UUID] = None
    asset_types: Optional[List[str]] = None
    rank: Optional[int] = None


class AssetTag(OuroModel):
    """A tag applied to an asset, manually or by the auto-tagger."""

    id: UUID
    asset_id: UUID
    tag_id: UUID
    tag: Tag
    source: Optional[str] = None
    confidence: Optional[float] = None
    user_id: Optional[UUID] = None
    created_at: Optional[datetime] = None


class Connection(OuroModel):
    """A graph edge between two assets (reference, component, action, …)."""

    id: UUID
    type: str
    source_id: UUID
    target_id: UUID
    source_asset_type: Optional[str] = None
    target_asset_type: Optional[str] = None
    source: Optional[AssetRef] = None
    target: Optional[AssetRef] = None
    action_id: Optional[UUID] = None
    user_id: Optional[UUID] = None
    created_at: Optional[datetime] = None
    last_updated: Optional[datetime] = None


class AssetCounts(OuroModel):
    views: int = 0
    comments: int = 0
    reactions: int = 0
    downloads: int = 0
    # Sats and USD cents; an asset can earn in both
    earnings_btc: int = 0
    earnings_usd: int = 0


class AssetPropertyRoute(OuroModel):
    """The route that produced a property value."""

    id: UUID
    name: Optional[str] = None
    name_url_slug: Optional[str] = None
    slug: Optional[str] = None
    url: Optional[str] = None


class AssetPropertyValue(OuroModel):
    """One value of a property: from Ouro itself or from a route run."""

    id: UUID
    value: Any = None
    uncertainty: Optional[float] = None
    source: Literal["platform", "route"]
    asset_version: Optional[int] = None
    freshness: Optional[Literal["current", "changed", "unavailable", "unknown"]] = None
    producer: Optional[str] = None
    method: Optional[str] = None
    conditions: Optional[Dict[str, Any]] = None
    status: Literal["active", "superseded"] = "active"
    created_at: Optional[datetime] = None
    action_id: Optional[UUID] = None
    route: Optional[AssetPropertyRoute] = None


class AssetProperty(OuroModel):
    """A property Ouro defines, with the values an asset has for it.

    Numbers are in ``unit``. Several routes can report the same property, so
    ``values`` may hold more than one; ``value`` is the first (a platform
    value, else the newest run's).
    """

    key: str
    label: str
    description: Optional[str] = None
    value_type: Literal["number", "integer", "boolean", "text", "json"]
    unit: Optional[str] = None
    asset_types: List[str] = Field(default_factory=list)
    category: Optional[str] = None
    decimals: Optional[int] = None
    values: List[AssetPropertyValue] = Field(default_factory=list)

    @property
    def value(self) -> Any:
        return self.values[0].value if self.values else None


class Engagement(AssetCounts):
    """Engagement split into external (non-owner) and bot-filtered signals."""

    quality_views: int = 0
    external_comments: int = 0
    external_reactions: int = 0
    uses: int = 0


class AssetLineageRun(OuroModel):
    """The route run that created an asset."""

    action_id: UUID
    created_at: Optional[datetime] = None
    #: ``{id, name, slug, url}`` of the route, when it still exists
    route: Optional[Dict[str, Any]] = None


class AssetLineageNode(OuroModel):
    """Where the asset itself sits in its family."""

    id: UUID
    asset_type: str
    lineage_role: Optional[AssetLineageRole] = None
    source_id: Optional[UUID] = None
    family_id: Optional[UUID] = None
    run: Optional[AssetLineageRun] = None


class DerivedAsset(Asset):
    """An asset folded under another, with the run that made it."""

    run: Optional[AssetLineageRun] = None


class AssetLineage(OuroModel):
    """An asset's place in its family: what it came from and what came from it."""

    asset: AssetLineageNode
    #: Sources up to the family root, nearest first
    sources: List[Asset] = Field(default_factory=list)
    #: On a variant, its family's newest variant when one came after it
    latest_variant: Optional[Asset] = None
    #: The whole family for a root; otherwise what came directly from this asset
    derived: List[DerivedAsset] = Field(default_factory=list)
    #: True when ``derived`` stopped at the server's limit (200)
    truncated: bool = False

    @model_validator(mode="before")
    @classmethod
    def _read_latest_version(cls, data: Any) -> Any:
        # A server from before the rename sends ``latest_version``.
        if isinstance(data, dict) and "latest_version" in data:
            data = dict(data)
            older = data.pop("latest_version")
            if data.get("latest_variant") is None:
                data["latest_variant"] = older
        return data


class AssetImpact(Engagement):
    asset_id: UUID
    asset_type: Optional[str] = None
    name: Optional[str] = None
    owner_user_id: Optional[UUID] = None
    popularity_7d: float = 0
    median_dwell_ms: Optional[float] = None
    quest_ids: List[UUID] = Field(default_factory=list)


class ImpactTotals(Engagement):
    assets: int = 0


class UserImpact(OuroModel):
    user_id: UUID
    since: Optional[datetime] = None
    aggregate: ImpactTotals
    assets: List[AssetImpact] = Field(default_factory=list)
