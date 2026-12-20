-- ============================================================================
-- 911 TANHUA CATEGORY SITE (911tanhua.com) — ISOLATED DATABASE + RPC BRIDGE
-- Completely isolated table + RPC family under the Chinese multi-source hub
-- (/chinese/tanhua911). Zero cross-category dedupe or fallback to any other
-- table.
--
-- Stream policy: playback URLs carry short-lived AliCDN auth_key tokens (~2h),
-- so ingest stores full_video_url = 'resolve' and playback resolves fresh HLS
-- manifests on demand via /api/911tanhua/resolve?id=<source_post_id>.
-- Thumbnail policy: new2.adjykj.com / pic.adjykj.com images are AES-128-CBC
-- encrypted at rest and decrypted transparently at /api/media.
-- ============================================================================

CREATE TABLE IF NOT EXISTS scraper.tanhua911_videos (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_site TEXT NOT NULL DEFAULT 'tanhua911',
    source_post_id TEXT NOT NULL,                  -- numeric playback id (e.g. '93954')
    content_type TEXT NOT NULL DEFAULT 'video',    -- always 'video' on 911tanhua.com
    title TEXT NOT NULL,                           -- original CJK title
    title_en TEXT,                                 -- English translation (UI display)
    slug TEXT,                                     -- watch slug (e.g. 'onlx8pqknl34' or 'fh-...')
    detail_url TEXT NOT NULL,                      -- https://911tanhua.com/watch/{slug}/
    full_video_url TEXT,                           -- 'resolve' sentinel
    video_mime_type TEXT DEFAULT 'application/x-mpegURL',
    thumbnail_url TEXT,                            -- https://new2.adjykj.com/upload_01/upload/...
    clean_thumbnail_url TEXT,
    quality_label VARCHAR(32) DEFAULT 'HD',
    quality_score INTEGER DEFAULT 720,
    duration_seconds INTEGER,
    duration_formatted VARCHAR(32),
    region TEXT,                                   -- primary category CN label
    region_en TEXT,                                -- primary category EN label
    resolution VARCHAR(32),                        -- e.g. '1280x720'
    categories TEXT[] DEFAULT '{tanhua911}',
    tags TEXT[] DEFAULT '{}',
    status TEXT DEFAULT 'active',
    published_at TIMESTAMPTZ,                      -- VideoObject uploadDate when available
    scraped_at TIMESTAMPTZ DEFAULT now(),
    updated_at TIMESTAMPTZ DEFAULT now(),
    raw_payload JSONB DEFAULT '{}'::jsonb,
    CONSTRAINT uq_tanhua911_videos UNIQUE (source_site, source_post_id)
);

ALTER TABLE scraper.tanhua911_videos ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS service_role_all_tanhua911_videos ON scraper.tanhua911_videos;
CREATE POLICY service_role_all_tanhua911_videos ON scraper.tanhua911_videos
    FOR ALL TO service_role USING (true) WITH CHECK (true);

DROP POLICY IF EXISTS anon_select_tanhua911_videos ON scraper.tanhua911_videos;
CREATE POLICY anon_select_tanhua911_videos ON scraper.tanhua911_videos
    FOR SELECT TO anon, authenticated USING (status = 'active');

GRANT SELECT ON scraper.tanhua911_videos TO anon, authenticated, service_role;

CREATE INDEX IF NOT EXISTS idx_tanhua911_quality_score ON scraper.tanhua911_videos(quality_score DESC);
CREATE INDEX IF NOT EXISTS idx_tanhua911_videos_source ON scraper.tanhua911_videos(source_site, source_post_id);
CREATE INDEX IF NOT EXISTS idx_tanhua911_videos_scraped ON scraper.tanhua911_videos(scraped_at DESC);
CREATE INDEX IF NOT EXISTS idx_tanhua911_videos_region ON scraper.tanhua911_videos(region);
CREATE INDEX IF NOT EXISTS idx_tanhua911_videos_tags ON scraper.tanhua911_videos USING gin(tags);
CREATE INDEX IF NOT EXISTS idx_tanhua911_videos_categories ON scraper.tanhua911_videos USING gin(categories);
CREATE INDEX IF NOT EXISTS idx_tanhua911_title_en ON scraper.tanhua911_videos(title_en);

-- BATCH UPSERT RPC (merges categories/tags on conflict so multi-category discovery accumulates)
CREATE OR REPLACE FUNCTION public.scraper_upsert_tanhua911_videos(items jsonb)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = scraper, public
AS $$
DECLARE
    inserted_count int := 0;
    updated_count int := 0;
BEGIN
    WITH raw_items AS (
        SELECT DISTINCT ON ((x->>'source_site'), (x->>'source_post_id'))
            COALESCE(x->>'source_site', 'tanhua911') AS source_site,
            (x->>'source_post_id') AS source_post_id,
            COALESCE(x->>'content_type', 'video') AS content_type,
            (x->>'title') AS title,
            (x->>'title_en') AS title_en,
            (x->>'slug') AS slug,
            (x->>'detail_url') AS detail_url,
            (x->>'full_video_url') AS full_video_url,
            COALESCE(x->>'video_mime_type', 'application/x-mpegURL') AS video_mime_type,
            (x->>'thumbnail_url') AS thumbnail_url,
            (x->>'clean_thumbnail_url') AS clean_thumbnail_url,
            COALESCE(x->>'quality_label', 'HD') AS quality_label,
            COALESCE((x->>'quality_score')::int, 720) AS quality_score,
            (x->>'duration_seconds')::int AS duration_seconds,
            (x->>'duration_formatted') AS duration_formatted,
            (x->>'region') AS region,
            (x->>'region_en') AS region_en,
            (x->>'resolution') AS resolution,
            COALESCE((SELECT array_agg(elem::text) FROM jsonb_array_elements_text(x->'categories') elem), ARRAY['tanhua911']::text[]) AS categories,
            COALESCE((SELECT array_agg(elem::text) FROM jsonb_array_elements_text(x->'tags') elem), ARRAY[]::text[]) AS tags,
            COALESCE(x->>'status', 'active') AS status,
            (x->>'published_at')::timestamptz AS published_at,
            COALESCE(x->'raw_payload', '{}'::jsonb) AS raw_payload
        FROM jsonb_array_elements(items) AS x
    ),
    upserted AS (
        INSERT INTO scraper.tanhua911_videos (
            source_site, source_post_id, content_type, title, title_en, slug,
            detail_url, full_video_url, video_mime_type, thumbnail_url,
            clean_thumbnail_url, quality_label, quality_score, duration_seconds,
            duration_formatted, region, region_en, resolution,
            categories, tags, status, published_at, raw_payload, updated_at
        )
        SELECT
            source_site, source_post_id, content_type, title, title_en, slug,
            detail_url, full_video_url, video_mime_type, thumbnail_url,
            clean_thumbnail_url, quality_label, quality_score, duration_seconds,
            duration_formatted, region, region_en, resolution,
            categories, tags, status, published_at, raw_payload, now()
        FROM raw_items
        ON CONFLICT (source_site, source_post_id) DO UPDATE SET
            content_type = EXCLUDED.content_type,
            title = EXCLUDED.title,
            title_en = COALESCE(EXCLUDED.title_en, scraper.tanhua911_videos.title_en),
            slug = COALESCE(EXCLUDED.slug, scraper.tanhua911_videos.slug),
            detail_url = EXCLUDED.detail_url,
            full_video_url = COALESCE(EXCLUDED.full_video_url, scraper.tanhua911_videos.full_video_url),
            video_mime_type = EXCLUDED.video_mime_type,
            thumbnail_url = COALESCE(EXCLUDED.thumbnail_url, scraper.tanhua911_videos.thumbnail_url),
            clean_thumbnail_url = COALESCE(EXCLUDED.clean_thumbnail_url, scraper.tanhua911_videos.clean_thumbnail_url),
            quality_label = EXCLUDED.quality_label,
            quality_score = GREATEST(COALESCE(EXCLUDED.quality_score, 0), COALESCE(scraper.tanhua911_videos.quality_score, 0)),
            duration_seconds = COALESCE(EXCLUDED.duration_seconds, scraper.tanhua911_videos.duration_seconds),
            duration_formatted = COALESCE(EXCLUDED.duration_formatted, scraper.tanhua911_videos.duration_formatted),
            region = COALESCE(EXCLUDED.region, scraper.tanhua911_videos.region),
            region_en = COALESCE(EXCLUDED.region_en, scraper.tanhua911_videos.region_en),
            resolution = COALESCE(EXCLUDED.resolution, scraper.tanhua911_videos.resolution),
            categories = COALESCE(
                (SELECT array_agg(DISTINCT elem) FROM unnest(
                    COALESCE(scraper.tanhua911_videos.categories, ARRAY[]::text[]) || COALESCE(EXCLUDED.categories, ARRAY[]::text[])
                ) AS elem),
                EXCLUDED.categories
            ),
            tags = COALESCE(
                (SELECT array_agg(DISTINCT elem) FROM unnest(
                    COALESCE(scraper.tanhua911_videos.tags, ARRAY[]::text[]) || COALESCE(EXCLUDED.tags, ARRAY[]::text[])
                ) AS elem),
                EXCLUDED.tags
            ),
            status = EXCLUDED.status,
            published_at = COALESCE(EXCLUDED.published_at, scraper.tanhua911_videos.published_at),
            raw_payload = CASE
                WHEN EXCLUDED.raw_payload = '{}'::jsonb THEN scraper.tanhua911_videos.raw_payload
                ELSE EXCLUDED.raw_payload
            END,
            updated_at = now()
        RETURNING (xmax = 0) AS is_insert
    )
    SELECT
        COUNT(*) FILTER (WHERE is_insert) AS ins,
        COUNT(*) FILTER (WHERE NOT is_insert) AS upd
    INTO inserted_count, updated_count
    FROM upserted;

    RETURN jsonb_build_object(
        'success', true,
        'inserted', inserted_count,
        'updated', updated_count,
        'total', inserted_count + updated_count
    );
END;
$$;

GRANT EXECUTE ON FUNCTION public.scraper_upsert_tanhua911_videos(jsonb) TO service_role;

-- QUERY RPC
CREATE OR REPLACE FUNCTION public.scraper_get_tanhua911_videos(
    p_source_site text DEFAULT NULL,
    p_content_type text DEFAULT NULL,
    p_category text DEFAULT NULL,
    p_tag text DEFAULT NULL,
    p_search text DEFAULT NULL,
    p_sort text DEFAULT 'newest',
    p_limit int DEFAULT 24,
    p_offset int DEFAULT 0
)
RETURNS SETOF scraper.tanhua911_videos
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = scraper, public
AS $$
BEGIN
    RETURN QUERY
    SELECT tv.*
    FROM scraper.tanhua911_videos tv
    WHERE (p_source_site IS NULL OR tv.source_site = p_source_site)
      AND (p_content_type IS NULL OR lower(trim(p_content_type)) = 'all' OR tv.content_type = lower(trim(p_content_type)))
      AND (p_category IS NULL OR lower(trim(p_category)) = 'all' OR tv.categories @> ARRAY[lower(trim(p_category))]
           OR lower(trim(p_category)) = lower(COALESCE(tv.region_en, ''))
           OR tv.region = trim(p_category))
      AND (p_tag IS NULL OR lower(trim(p_tag)) = 'all' OR tv.tags @> ARRAY[trim(p_tag)] OR tv.tags @> ARRAY[lower(trim(p_tag))])
      AND (p_search IS NULL OR tv.title ILIKE '%' || trim(p_search) || '%'
           OR tv.title_en ILIKE '%' || trim(p_search) || '%')
      AND tv.status = 'active'
      AND (tv.full_video_url IS NOT NULL AND tv.full_video_url <> '')
    ORDER BY
        CASE WHEN p_sort = 'newest' THEN COALESCE(tv.published_at, tv.scraped_at) END DESC NULLS LAST,
        CASE WHEN p_sort = 'quality' THEN tv.quality_score END DESC NULLS LAST,
        CASE WHEN p_sort = 'oldest' THEN COALESCE(tv.published_at, tv.scraped_at) END ASC NULLS LAST,
        tv.scraped_at DESC,
        tv.id DESC
    LIMIT p_limit
    OFFSET p_offset;
END;
$$;

GRANT EXECUTE ON FUNCTION public.scraper_get_tanhua911_videos(text, text, text, text, text, text, int, int) TO anon, authenticated, service_role;

-- COUNT RPC
CREATE OR REPLACE FUNCTION public.scraper_count_tanhua911_videos(
    p_source_site text DEFAULT NULL,
    p_content_type text DEFAULT NULL,
    p_category text DEFAULT NULL,
    p_tag text DEFAULT NULL,
    p_search text DEFAULT NULL
)
RETURNS bigint
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = scraper, public
AS $$
DECLARE
    v_count bigint;
BEGIN
    SELECT count(*) INTO v_count
    FROM scraper.tanhua911_videos tv
    WHERE (p_source_site IS NULL OR tv.source_site = p_source_site)
      AND (p_content_type IS NULL OR lower(trim(p_content_type)) = 'all' OR tv.content_type = lower(trim(p_content_type)))
      AND (p_category IS NULL OR lower(trim(p_category)) = 'all' OR tv.categories @> ARRAY[lower(trim(p_category))]
           OR lower(trim(p_category)) = lower(COALESCE(tv.region_en, ''))
           OR tv.region = trim(p_category))
      AND (p_tag IS NULL OR lower(trim(p_tag)) = 'all' OR tv.tags @> ARRAY[trim(p_tag)] OR tv.tags @> ARRAY[lower(trim(p_tag))])
      AND (p_search IS NULL OR tv.title ILIKE '%' || trim(p_search) || '%'
           OR tv.title_en ILIKE '%' || trim(p_search) || '%')
      AND tv.status = 'active'
      AND (tv.full_video_url IS NOT NULL AND tv.full_video_url <> '');
    RETURN v_count;
END;
$$;

GRANT EXECUTE ON FUNCTION public.scraper_count_tanhua911_videos(text, text, text, text, text) TO anon, authenticated, service_role;

-- GET BY ID RPC
CREATE OR REPLACE FUNCTION public.scraper_get_tanhua911_video_by_id(p_id text)
RETURNS SETOF scraper.tanhua911_videos
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = scraper, public
AS $$
BEGIN
    RETURN QUERY
    SELECT tv.*
    FROM scraper.tanhua911_videos tv
    WHERE (tv.id::text = p_id OR tv.source_post_id = p_id OR tv.slug = p_id)
      AND tv.status = 'active'
    LIMIT 1;
END;
$$;

GRANT EXECUTE ON FUNCTION public.scraper_get_tanhua911_video_by_id(text) TO anon, authenticated, service_role;

-- PARTIAL UPDATE: English titles (service-role only)
CREATE OR REPLACE FUNCTION public.scraper_update_tanhua911_title_en(items jsonb)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = scraper, public
AS $$
DECLARE
    updated_count int := 0;
BEGIN
    WITH batch AS (
        SELECT NULLIF(elem->>'id', '')                  AS id,
               NULLIF(elem->>'source_post_id', '')      AS source_post_id,
               NULLIF(left(elem->>'title_en', 255), '') AS title_en
        FROM jsonb_array_elements(items) AS elem
    )
    UPDATE scraper.tanhua911_videos tv
    SET title_en = b.title_en, updated_at = now()
    FROM batch b
    WHERE b.title_en IS NOT NULL
      AND (tv.id::text = b.id OR tv.source_post_id = b.source_post_id);
    GET DIAGNOSTICS updated_count = ROW_COUNT;
    RETURN jsonb_build_object('success', true, 'updated', updated_count);
END;
$$;

GRANT EXECUTE ON FUNCTION public.scraper_update_tanhua911_title_en(jsonb) TO service_role;

-- PARTIAL UPDATE: quality labels (service-role only)
CREATE OR REPLACE FUNCTION public.scraper_update_tanhua911_quality(items jsonb)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = scraper, public
AS $$
DECLARE
    updated_count int := 0;
BEGIN
    WITH upd AS (
        UPDATE scraper.tanhua911_videos tv
        SET quality_label = COALESCE(x.quality_label, tv.quality_label),
            quality_score = COALESCE(x.quality_score, tv.quality_score),
            resolution = COALESCE(x.resolution, tv.resolution),
            updated_at = now()
        FROM (
            SELECT (elem->>'id') AS id,
                   (elem->>'quality_label') AS quality_label,
                   (elem->>'quality_score')::int AS quality_score,
                   (elem->>'resolution') AS resolution
            FROM jsonb_array_elements(items) AS elem
        ) x
        WHERE tv.id::text = x.id
    )
    SELECT COUNT(*) INTO updated_count FROM upd;
    RETURN jsonb_build_object('success', true, 'updated', updated_count);
END;
$$;

GRANT EXECUTE ON FUNCTION public.scraper_update_tanhua911_quality(jsonb) TO service_role;

NOTIFY pgrst, 'reload schema';
