-- Agent Skills (stardelt/stardelt#4218, epic #4216 slice 2): reusable Markdown playbooks
-- in three scopes. A personal skill belongs to one person, a group skill to one group, and
-- a platform skill to everybody; the scope CHECK keeps each row's ownership unambiguous
-- and the partial unique indexes keep slugs unique within their scope.
-- NEVER edit this file after it has been merged; add 0058_*.sql instead.
CREATE TABLE agent_skill (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    slug TEXT NOT NULL,
    name TEXT NOT NULL,
    description TEXT NOT NULL,
    body TEXT NOT NULL,
    scope TEXT NOT NULL CHECK (scope IN ('personal', 'group', 'platform')),
    owner_sub TEXT,
    owner_group TEXT,
    default_mode TEXT CHECK (default_mode IN ('sql', 'ask', 'agent')),
    created_by TEXT NOT NULL,
    updated_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (
        (scope = 'personal' AND owner_sub IS NOT NULL AND owner_group IS NULL)
        OR (scope = 'group' AND owner_group IS NOT NULL AND owner_sub IS NULL)
        OR (scope = 'platform' AND owner_sub IS NULL AND owner_group IS NULL)
    )
);

CREATE UNIQUE INDEX agent_skill_personal_slug
    ON agent_skill (owner_sub, slug) WHERE scope = 'personal';

CREATE UNIQUE INDEX agent_skill_group_slug
    ON agent_skill (owner_group, slug) WHERE scope = 'group';

CREATE UNIQUE INDEX agent_skill_platform_slug
    ON agent_skill (slug) WHERE scope = 'platform';
