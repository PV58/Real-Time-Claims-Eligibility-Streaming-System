-- Run this in Snowflake (trial account is fine).
-- Creates a minimal table to store curated events as JSON plus key columns.

-- Optional: pick names you like
-- USE ROLE <your_role>;
-- USE WAREHOUSE <your_wh>;

CREATE DATABASE IF NOT EXISTS CLAIMS_STREAMING;
CREATE SCHEMA IF NOT EXISTS CLAIMS_STREAMING.RAW;

USE DATABASE CLAIMS_STREAMING;
USE SCHEMA RAW;

CREATE TABLE IF NOT EXISTS CURATED_CLAIMS_ELIGIBILITY_EVENTS (
  EVENT_ID STRING,
  EVENT_TYPE STRING,
  CLAIM_ID STRING,
  MEMBER_ID STRING,
  PROVIDER_ID STRING,
  PAYER_ID STRING,
  EVENT_TS STRING,
  PROCESSED_TS STRING,
  PAYLOAD_JSON VARIANT,
  INGESTED_AT TIMESTAMP_TZ
);

-- For idempotency later, you'd typically enforce uniqueness via MERGE logic.
-- Snowflake doesn't support classic primary key enforcement, so we use MERGE in the next iteration.

