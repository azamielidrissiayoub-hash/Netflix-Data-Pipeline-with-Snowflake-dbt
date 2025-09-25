🎬 Netflix Data Pipeline with Snowflake & dbt

This repository contains a complete data pipeline using Snowflake as the data warehouse and dbt for transformations.
It includes raw ingestion, staging models, dimension and fact tables, marts, macros, data tests, and automation scripts.

📁 Full Project Structure
1. Dependencies — requirements.txt
dbt-snowflake==1.5.0


2. dbt Profile — profiles.yml
netflix:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: your_account_here
      user: dbt
      password: dbtPassword123
      role: TRANSFORM
      database: MOVIELENS
      warehouse: COMPUTE_WH
      schema: DEV
      threads: 4
      client_session_keep_alive: False

3. dbt Project Configuration — dbt_project.yml
name: 'netflix'
version: '1.0.0'
config-version: 2

profile: 'netflix'

model-paths: ["models"]
analysis-paths: ["analyses"]
test-paths: ["tests"]
seed-paths: ["seeds"]
macro-paths: ["macros"]
snapshot-paths: ["snapshots"]

target-path: "target"
clean-targets:
  - "target"
  - "dbt_packages"

models:
  netflix:
    staging:
      +materialized: view
      +schema: staging
    dim:
      +materialized: table
      +schema: analytics
    fct:
      +materialized: table
      +schema: analytics
    mart:
      +materialized: view
      +schema: analytics

seeds:
  netflix:
    +schema: raw

📊 Data Models
4. Staging — models/staging/stg_movies.sql
{{ config(materialized='view') }}

WITH source AS (
    SELECT *
    FROM {{ source('raw', 'raw_movies') }}
),

cleaned_movies AS (
    SELECT
        movieId AS movie_id,
        title,
        genres,
        SPLIT_PART(title, ' (', -1) AS year,
        REPLACE(SPLIT_PART(title, ' (', 1), '"', '') AS clean_title
    FROM source
    WHERE title IS NOT NULL
)

SELECT *
FROM cleaned_movies

5. Staging — models/staging/stg_ratings.sql
{{ config(materialized='view') }}

WITH source AS (
    SELECT *
    FROM {{ source('raw', 'raw_ratings') }}
),

cleaned_ratings AS (
    SELECT
        userId AS user_id,
        movieId AS movie_id,
        rating,
        timestamp AS rated_at,
        DATEADD('second', timestamp, '1970-01-01') AS rated_date
    FROM source
    WHERE rating BETWEEN 0.5 AND 5.0
)

SELECT *
FROM cleaned_ratings

6. Staging — models/staging/stg_tags.sql
{{ config(materialized='view') }}

WITH source AS (
    SELECT *
    FROM {{ source('raw', 'raw_tags') }}
),

cleaned_tags AS (
    SELECT
        userId AS user_id,
        movieId AS movie_id,
        LOWER(TRIM(tag)) AS tag,
        timestamp AS tagged_at
    FROM source
    WHERE tag IS NOT NULL
)

SELECT *
FROM cleaned_tags

7. Dimension — models/dim/dim_movies.sql
{{ config(materialized='table') }}

WITH movies AS (
    SELECT *
    FROM {{ ref('stg_movies') }}
),

genre_exploded AS (
    SELECT
        movie_id,
        clean_title AS title,
        year,
        TRIM(genre.value) AS genre
    FROM movies,
    LATERAL FLATTEN(input => SPLIT(genres, '|')) genre
)

SELECT
    movie_id,
    title,
    year,
    genre,
    CURRENT_TIMESTAMP AS created_at
FROM genre_exploded

8. Dimension — models/dim/dim_users.sql
{{ config(materialized='table') }}

WITH user_ratings AS (
    SELECT
        user_id,
        COUNT(*) AS total_ratings,
        AVG(rating) AS avg_rating,
        MIN(rated_date) AS first_rating_date,
        MAX(rated_date) AS last_rating_date
    FROM {{ ref('stg_ratings') }}
    GROUP BY user_id
),

user_tags AS (
    SELECT
        user_id,
        COUNT(DISTINCT movie_id) AS movies_tagged,
        COUNT(DISTINCT tag) AS unique_tags_used
    FROM {{ ref('stg_tags') }}
    GROUP BY user_id
)

SELECT
    ur.user_id,
    ur.total_ratings,
    ur.avg_rating,
    ur.first_rating_date,
    ur.last_rating_date,
    COALESCE(ut.movies_tagged, 0) AS movies_tagged,
    COALESCE(ut.unique_tags_used, 0) AS unique_tags_used,
    CASE 
        WHEN ur.total_ratings > 100 THEN 'Power User'
        WHEN ur.total_ratings > 50 THEN 'Active User'
        WHEN ur.total_ratings > 10 THEN 'Regular User'
        ELSE 'Casual User'
    END AS user_segment,
    CURRENT_TIMESTAMP AS created_at
FROM user_ratings ur
LEFT JOIN user_tags ut ON ur.user_id = ut.user_id

9. Fact — models/fct/fct_ratings.sql
{{ config(materialized='table') }}

WITH ratings AS (
    SELECT *
    FROM {{ ref('stg_ratings') }}
),

movies AS (
    SELECT *
    FROM {{ ref('dim_movies') }}
)

SELECT
    r.rating_id,
    r.user_id,
    r.movie_id,
    m.title,
    m.genre,
    r.rating,
    r.rated_date,
    EXTRACT(YEAR FROM r.rated_date) AS rating_year,
    EXTRACT(MONTH FROM r.rated_date) AS rating_month,
    CASE 
        WHEN r.rating >= 4.0 THEN 'High'
        WHEN r.rating >= 3.0 THEN 'Medium'
        ELSE 'Low'
    END AS rating_category,
    CURRENT_TIMESTAMP AS created_at
FROM ratings r
JOIN movies m ON r.movie_id = m.movie_id

10. Mart — models/mart/mart_movies.sql
{{ config(materialized='view') }}

WITH movie_stats AS (
    SELECT
        movie_id,
        title,
        genre,
        COUNT(*) AS rating_count,
        AVG(rating) AS avg_rating,
        MIN(rated_date) AS first_rating,
        MAX(rated_date) AS last_rating
    FROM {{ ref('fct_ratings') }}
    GROUP BY movie_id, title, genre
),

genre_stats AS (
    SELECT
        genre,
        COUNT(DISTINCT movie_id) AS movie_count,
        AVG(avg_rating) AS genre_avg_rating,
        SUM(rating_count) AS total_ratings
    FROM movie_stats
    GROUP BY genre
)

SELECT
    ms.movie_id,
    ms.title,
    ms.genre,
    ms.rating_count,
    ms.avg_rating,
    gs.movie_count AS genre_movie_count,
    gs.genre_avg_rating,
    gs.total_ratings AS genre_total_ratings,
    CASE 
        WHEN ms.rating_count > 100 AND ms.avg_rating >= 4.0 THEN 'Popular & High Rated'
        WHEN ms.rating_count > 50 THEN 'Popular'
        WHEN ms.avg_rating >= 4.0 THEN 'High Rated'
        ELSE 'Standard'
    END AS popularity_category,
    CURRENT_TIMESTAMP AS analyzed_at
FROM movie_stats ms
JOIN genre_stats gs ON ms.genre = gs.genre

🔧 Helper Macros
11. Quality Test Macros — macros/quality_tests.sql
{% macro test_no_null_values(model, column_name) %}
    SELECT COUNT(*)
    FROM {{ model }}
    WHERE {{ column_name }} IS NULL
{% endmacro %}

{% macro test_unique_values(model, column_name) %}
    SELECT COUNT(*) 
    FROM (
        SELECT {{ column_name }}
        FROM {{ model }}
        GROUP BY {{ column_name }}
        HAVING COUNT(*) > 1
    ) duplicates
{% endmacro %}

🧪 Data Tests
12. Schema & Tests — models/schema.yml
version: 2

sources:
  - name: raw
    database: MOVIELENS
    schema: RAW
    tables:
      - name: raw_movies
      - name: raw_ratings
      - name: raw_tags
      - name: raw_genome_scores
      - name: raw_genome_tags
      - name: raw_links

models:
  - name: stg_movies
    description: "Cleaned movie data from raw source"
    columns:
      - name: movie_id
        description: "Unique movie identifier"
        tests:
          - not_null
          - unique
      - name: title
        description: "Movie title with year"
        tests:
          - not_null

  - name: dim_movies
    description: "Movie dimension table with exploded genres"
    columns:
      - name: movie_id
        tests:
          - not_null
          - unique
      - name: genre
        tests:
          - not_null

  - name: fct_ratings
    description: "Fact table for movie ratings"
    columns:
      - name: rating_id
        tests:
          - not_null
          - unique
      - name: rating
        tests:
          - not_null
          - dbt_utils.accepted_range:
              min_value: 0.5
              max_value: 5.0

🚀 Run Scripts
13. Linux / macOS — run_pipeline.sh
#!/bin/bash

echo "🎬 Starting Netflix Data Pipeline..."

# Activate virtual environment
source venv/bin/activate

# Test connection
echo "🔧 Testing dbt connection..."
dbt debug

# Run all models
echo "🔄 Running dbt models..."
dbt run

# Run tests
echo "🧪 Running data tests..."
dbt test

# Generate documentation
echo "📚 Generating documentation..."
dbt docs generate

echo "✅ Pipeline completed successfully!"

14. Windows — run_pipeline.ps1
# Netflix Data Pipeline Runner for Windows

Write-Host "🎬 Starting Netflix Data Pipeline..." -ForegroundColor Green

# Activate virtual environment
.\venv\Scripts\Activate.ps1

# Test connection
Write-Host "🔧 Testing dbt connection..." -ForegroundColor Yellow
dbt debug

# Run all models
Write-Host "🔄 Running dbt models..." -ForegroundColor Yellow
dbt run

# Run tests
Write-Host "🧪 Running data tests..." -ForegroundColor Yellow
dbt test

# Generate documentation
Write-Host "🔚 Generating documentation..." -ForegroundColor Yellow
dbt docs generate

Write-Host "✅ Pipeline completed successfully!" -ForegroundColor Green

📝 Environment File
15. Example environment variables — .env.example
SNOWFLAKE_ACCOUNT=your_account
SNOWFLAKE_USER=dbt
SNOWFLAKE_PASSWORD=dbtPassword123
SNOWFLAKE_DATABASE=MOVIELENS
SNOWFLAKE_SCHEMA=RAW
SNOWFLAKE_WAREHOUSE=COMPUTE_WH

⚙️ Git Settings
16. .gitignore
# dbt
/target/
/dbt_packages/
/logs/

# Python
__pycache__/
*.pyc
venv/
.env

# OS
.DS_Store
Thumbs.db

# IDE
.vscode/
.idea/

📋 Full Snowflake Setup Script
17. snowflake_setup.sql

Complete Snowflake setup: roles, user, warehouse, schemas, raw tables, S3 stage, file loads, source views, and permissions.

-- Netflix Data Pipeline - Snowflake Setup Script
-- Complete setup including stages, tables, and permissions

-- =====================================
-- STEP 1: Use admin role and create transform role
-- =====================================
USE ROLE ACCOUNTADMIN;

-- Create transform role
CREATE ROLE IF NOT EXISTS TRANSFORM;
GRANT ROLE TRANSFORM TO ROLE ACCOUNTADMIN;

-- Create warehouse
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 300
  AUTO_RESUME = TRUE;

GRANT OPERATE ON WAREHOUSE COMPUTE_WH TO ROLE TRANSFORM;

-- =====================================
-- STEP 2: Create dbt user
-- =====================================
CREATE USER IF NOT EXISTS dbt
  PASSWORD = 'dbtPassword123'
  LOGIN_NAME = 'dbt'
  MUST_CHANGE_PASSWORD = FALSE
  DEFAULT_WAREHOUSE = COMPUTE_WH
  DEFAULT_ROLE = TRANSFORM
  DEFAULT_NAMESPACE = MOVIELENS.RAW
  COMMENT = 'DBT user for Netflix data transformations';

ALTER USER dbt SET TYPE = LEGACY_SERVICE;
GRANT ROLE TRANSFORM TO USER dbt;

-- =====================================
-- STEP 3: Create database and schema
-- =====================================
CREATE DATABASE IF NOT EXISTS MOVIELENS;
CREATE SCHEMA IF NOT EXISTS MOVIELENS.RAW;
CREATE SCHEMA IF NOT EXISTS MOVIELENS.STAGING;
CREATE SCHEMA IF NOT EXISTS MOVIELENS.ANALYTICS;

-- =====================================
-- STEP 4: Grant permissions
-- =====================================
GRANT ALL ON WAREHOUSE COMPUTE_WH TO ROLE TRANSFORM;
GRANT ALL ON DATABASE MOVIELENS TO ROLE TRANSFORM;
GRANT ALL ON ALL SCHEMAS IN DATABASE MOVIELENS TO ROLE TRANSFORM;
GRANT ALL ON FUTURE SCHEMAS IN DATABASE MOVIELENS TO ROLE TRANSFORM;
GRANT ALL ON ALL TABLES IN DATABASE MOVIELENS TO ROLE TRANSFORM;
GRANT ALL ON FUTURE TABLES IN DATABASE MOVIELENS TO ROLE TRANSFORM;
GRANT ALL ON ALL VIEWS IN DATABASE MOVIELENS TO ROLE TRANSFORM;
GRANT ALL ON FUTURE VIEWS IN DATABASE MOVIELENS TO ROLE TRANSFORM;

-- =====================================
-- STEP 5: Create S3 stage
-- =====================================
USE WAREHOUSE COMPUTE_WH;
USE DATABASE MOVIELENS;
USE SCHEMA RAW;

CREATE OR REPLACE STAGE netflixstage
  URL = 's3://ntx-3##/'
  CREDENTIALS = (
    AWS_KEY_ID = 'AKIATUR7CZ75FX4####'
    AWS_SECRET_KEY = 'YuXDoaQF0MgfwYJJx1ERNvGpPdenAuRpaHYb#####'
  )
  FILE_FORMAT = (
    TYPE = 'CSV'
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  );

-- =====================================
-- STEP 6: Create raw tables and load data
-- =====================================

-- Movies table
CREATE OR REPLACE TABLE raw_movies (
    movieId INTEGER,
    title STRING,
    genres STRING,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

COPY INTO raw_movies (movieId, title, genres)
FROM '@netflixstage/movies.csv'
FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
ON_ERROR = 'CONTINUE';

-- Ratings table
CREATE OR REPLACE TABLE raw_ratings (
    userId INTEGER,
    movieId INTEGER,
    rating FLOAT,
    timestamp BIGINT,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

COPY INTO raw_ratings (userId, movieId, rating, timestamp)
FROM '@netflixstage/ratings.csv'
FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
ON_ERROR = 'CONTINUE';

-- Tags table
CREATE OR REPLACE TABLE raw_tags (
    userId INTEGER,
    movieId INTEGER,
    tag STRING,
    timestamp BIGINT,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

COPY INTO raw_tags (userId, movieId, tag, timestamp)
FROM '@netflixstage/tags.csv'
FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
ON_ERROR = 'CONTINUE';

-- Genome scores table
CREATE OR REPLACE TABLE raw_genome_scores (
    movieId INTEGER,
    tagId INTEGER,
    relevance FLOAT,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

COPY INTO raw_genome_scores (movieId, tagId, relevance)
FROM '@netflixstage/genome-scores.csv'
FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
ON_ERROR = 'CONTINUE';

-- Genome tags table
CREATE OR REPLACE TABLE raw_genome_tags (
    tagId INTEGER,
    tag STRING,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

COPY INTO raw_genome_tags (tagId, tag)
FROM '@netflixstage/genome-tags.csv'
FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
ON_ERROR = 'CONTINUE';

-- Links table
CREATE OR REPLACE TABLE raw_links (
    movieId INTEGER,
    imdbId INTEGER,
    tmdbId INTEGER,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

COPY INTO raw_links (movieId, imdbId, tmdbId)
FROM '@netflixstage/links.csv'
FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"')
ON_ERROR = 'CONTINUE';

-- =====================================
-- STEP 7: Verify data loading
-- =====================================
SELECT 'Movies' AS table_name, COUNT(*) AS row_count FROM raw_movies
UNION ALL
SELECT 'Ratings', COUNT(*) FROM raw_ratings
UNION ALL
SELECT 'Tags', COUNT(*) FROM raw_tags
UNION ALL
SELECT 'Genome Scores', COUNT(*) FROM raw_genome_scores
UNION ALL
SELECT 'Genome Tags', COUNT(*) FROM raw_genome_tags
UNION ALL
SELECT 'Links', COUNT(*) FROM raw_links;

-- =====================================
-- STEP 8: Create views for dbt sources
-- =====================================
CREATE OR REPLACE VIEW movielens.raw.src_movies AS 
SELECT * FROM movielens.raw.raw_movies;

CREATE OR REPLACE VIEW movielens.raw.src_ratings AS 
SELECT * FROM movielens.raw.raw_ratings;

CREATE OR REPLACE VIEW movielens.raw.src_tags AS 
SELECT * FROM movielens.raw.raw_tags;

CREATE OR REPLACE VIEW movielens.raw.src_genome_scores AS 
SELECT * FROM movielens.raw.raw_genome_scores;

CREATE OR REPLACE VIEW movielens.raw.src_genome_tags AS 
SELECT * FROM movielens.raw.raw_genome_tags;

CREATE OR REPLACE VIEW movielens.raw.src_links AS 
SELECT * FROM movielens.raw.raw_links;

-- Grant permissions on views
GRANT SELECT ON ALL VIEWS IN SCHEMA MOVIELENS.RAW TO ROLE TRANSFORM;

SELECT 'Snowflake setup completed successfully!' AS status;


Security note: The AWS credentials and any passwords shown here are placeholders. Replace them with secure credentials stored in a secrets manager or environment variables. Never commit real secrets to Git.

🎯 How to Use
Create the repository locally:
git clone https://github.com/azamielidrissiayoub-hash/Netflix-Data-Pipeline-with-Snowflake-dbt.git
cd Netflix-Data-Pipeline-with-Snowflake-dbt

Run Snowflake setup:

Copy and paste the content of snowflake_setup.sql into a Snowflake worksheet and run it.

Install and run dbt:
python -m venv venv
source venv/bin/activate   # On Windows: .\venv\Scripts\Activate.ps1
pip install -r requirements.txt
dbt run
dbt test
dbt docs generate


✅ The project is now ready to push to Git and start using!
