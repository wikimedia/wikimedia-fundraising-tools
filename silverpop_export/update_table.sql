SET autocommit = 1;
SELECT @recurringUpgradeType := value FROM civicrm.civicrm_option_value WHERE name = 'Recurring Upgrade';
SELECT @recurringUpgradeTypeDecline := value FROM civicrm.civicrm_option_value WHERE name = 'Recurring Upgrade Decline';
SELECT @recurringDowngradeType := value FROM civicrm.civicrm_option_value WHERE name = 'Recurring Downgrade';
SELECT @directMailType := value FROM civicrm.civicrm_option_value WHERE name = 'Direct Mail';
SELECT @leadGenSignupType := value FROM civicrm.civicrm_option_value WHERE name = 'Lead Generation Signup';
SELECT @smsConsentGivenType := value FROM civicrm.civicrm_option_value WHERE name = 'sms_consent_given';
SELECT @doubleOptInType := value FROM civicrm.civicrm_option_value WHERE name = 'Double Opt-In';
SELECT @activityTargets := value FROM civicrm.civicrm_option_value WHERE name = 'Activity Targets';
SELECT @activitySource := value FROM civicrm.civicrm_option_value WHERE name = 'Activity Source';
SELECT @segmentChangedField := value FROM civicrm.civicrm_option_value WHERE name = 'donor_segment_overall';
SELECT @paypalProcessor := id FROM civicrm.civicrm_payment_processor WHERE name = 'paypal' AND is_test = 0;
SELECT @paypal_ecProcessor := id FROM civicrm.civicrm_payment_processor WHERE name = 'paypal_ec' AND is_test = 0;
SELECT @pgStageOptionGroup := option_group_id FROM civicrm.civicrm_custom_field WHERE name = 'pg_stage';
SELECT @relationshipManagerOptionGroup := option_group_id FROM civicrm.civicrm_custom_field WHERE name = 'relationship_manager';
SELECT @consentSourceOptionGroup := option_group_id FROM civicrm.civicrm_custom_field WHERE name = 'consent_source';
SELECT @consentSourceDonationForm := value
  FROM civicrm.civicrm_option_value
  WHERE option_group_id = @consentSourceOptionGroup AND name = 'Donation_form';
SELECT @pgCommitmentType := value FROM civicrm.civicrm_option_value WHERE name = 'PG - Pledge Confirmed';
SELECT @stockInstrument := ov.value
  FROM civicrm.civicrm_option_value ov
  INNER JOIN civicrm.civicrm_option_group og ON og.id = ov.option_group_id
  WHERE og.name = 'payment_instrument' AND ov.name = 'Stock';
SELECT @matchedGiftType := value FROM civicrm.civicrm_option_value WHERE name = 'matched_gift';

-- Updates the silverpop_export table

-- Explanation of tables (as of now, still being re-worked).
-- silverpop_export_staging - summarised contact data with complexities around country, language, opt in, opt out resolved
-- silverpop_missing_countries - support table for building the above table
-- silverpop_email_map - summary table of contact data where we want 'the one that has this data', provides master_id
--    for later filtering.
-- silverpop_export_stat aggregate data about contact's contributions
-- silverpop_export_latest - data about contact's most recent donation
-- silverpop_export_highest - data about contact's highest donation
-- silverpop_export - collation of data from above tables
-- silverpop_export_view - collation of data from above tables + formatting.
-- silverpop_update_world - table of emails updated in our update timeframe. Only emails from this table
--    need to be changed in our incremental update.
-- silverpop_countrylangs - look up of our best guess of the language associated with the donor's country if we
--   don't know their language
-- silverpop_latest_direct_mail - data about contact's most recent direct mail activity in the last 12 months
--   (noting that direct mail appeals older than 12 months will not be removed from contacts until they are modified)
-- silverpop_export_leadgen - data about contact's most recent completed Lead Generation Signup activity
-- silverpop_export_sms_optin - data about contact's most optin for SMS from the donation form

-- The point of silverpop_export is presumably that it is more performant than skipping straight to silverpop_export_view
-- although I believe that theory needs testing.

-- Rebuild stats table routine
-- this should go in it's own file but will create complexities around other
-- unmerged commits so not at this stage.
-- Note the whole thing is in a transaction so it always has integrity.
BEGIN;
  -- Delete stats for any rows in our change set (means we just need to insert
  -- Query OK, 776384 rows affected (47.62 sec)
  DELETE stat FROM silverpop_update_world t INNER JOIN silverpop_export_stat stat ON t.email = stat.email;

  -- Rebuild previous-segment data
  -- wmf_donor_history rows hold the new segment value, written on every insert & update,
  -- with changed_fields recording which fields changed. So the most recent row has the
  -- log_date for the change to the current segment and the row before it is the previous segment.
  -- Contacts whose only segment-change row is their insert row have no previous segment & get no row here.
  -- 9763 rows across all contacts took 2min, but may be more with more data in the future
  DELETE sc FROM silverpop_update_world t
    INNER JOIN civicrm.civicrm_email e ON e.email = t.email AND e.is_primary = 1
    INNER JOIN silverpop_export_segment_change sc ON sc.contact_id = e.contact_id;

  INSERT INTO silverpop_export_segment_change (
    contact_id,
    previous_segment,
    previous_segment_change_date
  )
  SELECT
    entity_id,
    previous_segment,
    log_date as previous_segment_change_date
  FROM (
    SELECT
      ROW_NUMBER() OVER w as rank,
      -- the next-older segment-change row holds the segment the donor changed from
      LEAD(h.donor_segment_overall) OVER w as previous_segment,
      h.log_date,
      h.entity_id
    FROM civicrm.wmf_donor_history h
    INNER JOIN civicrm.civicrm_email e ON e.contact_id = h.entity_id AND e.is_primary = 1
    INNER JOIN silverpop_update_world t ON t.email = e.email
    -- changed_fields is serialized with CHAR(1) separator-bookends
    WHERE h.changed_fields LIKE CONCAT('%', CHAR(1), @segmentChangedField, CHAR(1), '%')
    WINDOW w AS (PARTITION BY h.entity_id ORDER BY h.log_date DESC, h.log_id DESC)
  ) segment_changes
  -- this IS NOT NULL prevents insert only histories from being added
  WHERE segment_changes.rank = 1 AND segment_changes.previous_segment IS NOT NULL;

  -- Rebuild last one-time-gift amount change data.
  -- For each contact we get the most recent otg along with the most recent earlier otg
  -- of a different amount, in original currency, skipping gifts in a different currency.
  -- Contacts whose one-time gifts are all the same amount (or with no same-currency history)
  -- get no row here.
  -- 1m40s with 400k contacts in update_world
  DELETE oc FROM silverpop_update_world t
    INNER JOIN civicrm.civicrm_email e ON e.email = t.email AND e.is_primary = 1
    INNER JOIN silverpop_export_otg_change oc ON oc.contact_id = e.contact_id;

  INSERT INTO silverpop_export_otg_change (
    contact_id,
    last_otg_amount_change,
    last_otg_amount_change_date
  )
  WITH otg AS (
    SELECT c.contact_id as contact_id, c.receive_date, extra.original_amount, extra.original_currency
    FROM silverpop_update_world t
    INNER JOIN civicrm.civicrm_email e ON e.email = t.email AND e.is_primary = 1
    INNER JOIN civicrm.civicrm_contribution c ON c.contact_id = e.contact_id
    INNER JOIN civicrm.wmf_contribution_extra extra ON extra.entity_id = c.id
    WHERE c.contribution_recur_id IS NULL
      AND c.contribution_status_id = 1
      AND c.total_amount > 0
  )
  SELECT
    before_change.contact_id,
    before_change.last_otg_amount_change,
    -- the change took effect at the first donation after the changed amount donation
    MIN(after_change.receive_date) as last_otg_amount_change_date
  FROM (
    SELECT
      donor.entity_id as contact_id,
      donor.last_donation_currency as last_donation_currency,
      MAX(otg.receive_date) as receive_date,
      -- get the amount at the max date, i.e. the latest donation that differs from current
      -- and calculate the difference between this amount and the last one time gift (otg)
      -- amount - note this is held in last_donation_amount - if the amount is not
      -- different to the amount held in this field is is filtered by the INNER JOIN, so
      -- this sql is a trick to order by receive date (within the join criteria, and then
      -- extract the amount for the contribution on the highest date).
      donor.last_donation_amount - CAST(SUBSTRING_INDEX(
          MAX(CONCAT(otg.receive_date, '|', otg.original_amount)),
          '|', -1) AS DECIMAL(20, 2)) as last_otg_amount_change
    FROM civicrm.wmf_donor donor
    INNER JOIN otg ON otg.contact_id = donor.entity_id
      AND otg.original_currency = donor.last_donation_currency
      -- Note that last_donation_amount here is the last otg (one time gift) amount (despite the name).
      AND otg.original_amount <> donor.last_donation_amount
    WHERE donor.last_otg_donation_date IS NOT NULL
    GROUP BY donor.entity_id
  ) before_change
  INNER JOIN otg after_change ON after_change.contact_id = before_change.contact_id
    AND after_change.original_currency = before_change.last_donation_currency
    AND after_change.receive_date > before_change.receive_date
  GROUP BY before_change.contact_id;

  -- INSERT new contact rows into export stats table
  -- following timing on staging with 7 days - likely similar to peak volume with a shorter period.
  -- Query OK, 776383 rows affected (1 min 25.41 sec)
  INSERT INTO silverpop_export_stat (
   email,
   all_funds_latest_donation_date,
   all_funds_latest_otg_donation_date,
   all_funds_lifetime_usd_total,
   foundation_donation_count,
   foundation_first_donation_date,
   all_funds_first_donation_date,
   first_donation_usd,
   first_donation_was_recur,
   last_recurring_amount_change,
   last_recurring_amount_change_date,
   last_otg_amount_change,
   last_otg_amount_change_date,
   endowment_first_donation_date,
   endowment_number_donations,
   donor_segment_id,
   donor_segment_overall,
   previous_segment,
   previous_segment_change_date,
   daf_contact_id,
   years_consecutive,
   donor_status_bin,
   donor_status_overall_bin,
   donor_status_otg_bin,
   donor_status_recur_overall_bin,
   donor_status_recur_month_bin,
   donor_status_recur_year_bin,
   all_funds_total_2019_2020,
   all_funds_total_2020_2021,
   all_funds_total_2021_2022,
   all_funds_total_2022_2023,
   all_funds_total_2023_2024,
   all_funds_total_2024_2025,
   all_funds_total_2025_2026,
   all_funds_total_2026_2027
  )
  SELECT
    e.email,
    MAX(donor.all_funds_last_donation_date) as all_funds_latest_donation_date,
    MAX(donor.last_otg_donation_date) as all_funds_latest_otg_donation_date,
    COALESCE(SUM(donor.lifetime_including_endowment), 0) as all_funds_lifetime_usd_total,
    COALESCE(SUM(donor.number_donations), 0) as foundation_donation_count,
    MIN(donor.first_donation_date) as foundation_first_donation_date,
    MIN(donor.all_funds_first_donation_date) as all_funds_first_donation_date,
    -- Bit of an ugly technique here to concatenate the date and the value per row and
    -- then find the min of these and pull out the value (after the | or just the last character)
    CAST(SUBSTRING_INDEX(
        MIN(CONCAT(donor.all_funds_first_donation_date, '|', donor.first_donation_usd)),
        '|', -1
      ) AS DECIMAL(20, 2)) as first_donation_usd,
    RIGHT(MIN(CONCAT(
      donor.all_funds_first_donation_date,
      COALESCE(donor.first_donation_was_recur, 0)
    )), 1) as first_donation_was_recur,
    CAST(SUBSTRING_INDEX(
        MAX(CONCAT(donor.last_recurring_amount_change_date, '|', donor.last_recurring_amount_change)),
        '|', -1
      ) AS DECIMAL(20, 2)) as last_recurring_amount_change,
    MAX(donor.last_recurring_amount_change_date) as last_recurring_amount_change_date,
    -- Both values come from the contact with the most recent last_otg_donation_date
    CAST(NULLIF(SUBSTRING_INDEX(
        MAX(CONCAT(donor.last_otg_donation_date, '|', COALESCE(otg.last_otg_amount_change, ''))),
        '|', -1), '') AS DECIMAL(20, 2)) as last_otg_amount_change,
    NULLIF(SUBSTRING_INDEX(
        MAX(CONCAT(donor.last_otg_donation_date, '|', COALESCE(otg.last_otg_amount_change_date, ''))),
        '|', -1), '') as last_otg_amount_change_date,
    MIN(donor.endowment_first_donation_date) as endowment_first_donation_date,
    COALESCE(SUM(donor.endowment_number_donations), 0) as endowment_number_donations,
    -- we use MIN because the higher priority values are lower - ie Major Donor is 100 and
    -- mid-tier is 200. If combining 2 merge-like donors we want to treat them as Major Donor
    -- if choosing between 100 & 200.
    MIN(donor.donor_segment_id) as donor_segment_id,
    MIN(donor.donor_segment_overall) as donor_segment_overall,
    -- We take the previous segment from the contact with the lower current segment, i.e. the one who gave more.
    NULLIF(SUBSTRING_INDEX(
        MIN(CONCAT(donor.donor_segment_overall, '|', COALESCE(seg.previous_segment, ''))),
        '|', -1), '') as previous_segment,
    NULLIF(SUBSTRING_INDEX(
        MIN(CONCAT(donor.donor_segment_overall, '|', COALESCE(seg.previous_segment_change_date, ''))),
        '|', -1), '') as previous_segment_change_date,
    -- The contact id of a DAF, if the contact has one.
    -- Subquery rather than a join so contacts with more than one DAF relationship
    -- don't mess up the aggregate.
    -- As a lower-priority fallback (when there's no DAF relationship), a contact
    -- who has given a Donor Advised Fund gift is treated as their own DAF contact.
    MIN(COALESCE(
      (
        SELECT MIN(rel.far_contact_id)
        FROM civicrm.civicrm_relationship_cache rel
        WHERE rel.near_contact_id = e.contact_id
          AND rel.far_relation = 'Holds a Donor Advised Fund of'
          AND is_active = 1
      ),
      CASE WHEN daf_gift.contact_id IS NOT NULL THEN e.contact_id END
    )) as daf_contact_id,
    MAX(donor.years_consecutive) as years_consecutive,
    -- Status values are trickier - if we want to combine one lybunt (35) record
    -- and one new (25) record, the correct answer is 'consecutive' (20). So
    -- we translate to bitwise flags for the merge, then check flags in the
    -- output view.
    BIT_OR(
      CASE
        WHEN donor.donor_status_id =  2 THEN 2048 -- B'100000000000'
        WHEN donor.donor_status_id =  4 THEN 1024 -- B'010000000000'
        WHEN donor.donor_status_id =  6 THEN  512 -- B'001000000000'
        WHEN donor.donor_status_id =  8 THEN  256 -- B'000100000000'
        WHEN donor.donor_status_id = 12 THEN  128 -- B'000010000000'
        WHEN donor.donor_status_id = 14 THEN   64 -- B'000001000000'
        WHEN donor.donor_status_id = 16 THEN   32 -- B'000000100000'
        WHEN donor.donor_status_id = 20 THEN   24 -- B'000000011000'
        WHEN donor.donor_status_id = 25 THEN   16 -- B'000000010000'
        WHEN donor.donor_status_id = 30 THEN   20 -- B'000000010100'
        WHEN donor.donor_status_id = 35 THEN    8 -- B'000000001000'
        WHEN donor.donor_status_id = 50 THEN    4 -- B'000000000100'
        WHEN donor.donor_status_id = 60 THEN    2 -- B'000000000010'
        WHEN donor.donor_status_id = 70 THEN    1 -- B'000000000001'
        WHEN donor.donor_status_id = 1000 THEN  0
        ELSE 0
      END
    ) as donor_status_bin,
    BIT_OR(
      CASE
        -- Bits are gave this year (16), gave last year (8), gave year before last (4), gave 2-5 years ago (2), gave > 5 years ago (1)
        WHEN donor.donor_status_overall = 10 THEN 24 -- B'11000'
        WHEN donor.donor_status_overall = 20 THEN 17 -- B'10001'
        WHEN donor.donor_status_overall = 30 THEN 16 -- B'10000'
        WHEN donor.donor_status_overall = 40 THEN 12 -- B'01100'
        WHEN donor.donor_status_overall = 50 THEN  9 -- B'01001'
        WHEN donor.donor_status_overall = 60 THEN  8 -- B'01000'
        WHEN donor.donor_status_overall = 70 THEN  4 -- B'00100'
        WHEN donor.donor_status_overall = 80 THEN  2 -- B'00010'
        WHEN donor.donor_status_overall = 90 THEN  1 -- B'00001'
        WHEN donor.donor_status_overall = 99 THEN  0
        ELSE 0
      END
    ) as donor_status_overall_bin,
    BIT_OR(
      CASE
        -- Bits are gave this year (16), gave last year (8), gave year before last (4), gave 2-5 years ago (2), gave > 5 years ago (1)
        WHEN donor.donor_status_otg = 10 THEN 24 -- B'11000'
        WHEN donor.donor_status_otg = 20 THEN 17 -- B'10001'
        WHEN donor.donor_status_otg = 30 THEN 16 -- B'10000'
        WHEN donor.donor_status_otg = 40 THEN 12 -- B'01100'
        WHEN donor.donor_status_otg = 50 THEN  9 -- B'01001'
        WHEN donor.donor_status_otg = 60 THEN  8 -- B'01000'
        WHEN donor.donor_status_otg = 70 THEN  4 -- B'00100'
        WHEN donor.donor_status_otg = 80 THEN  2 -- B'00010'
        WHEN donor.donor_status_otg = 90 THEN  1 -- B'00001'
        WHEN donor.donor_status_otg = 99 THEN  0
        ELSE 0
      END
    ) as donor_status_otg_bin,
    BIT_OR(
      CASE
        -- Bits are new (32), active (16), paused (8), failing (4), failed (2), cancelled (1)
        WHEN donor.donor_status_recur_overall = 15 THEN 16 -- B'010000'
        WHEN donor.donor_status_recur_overall = 25 THEN 32 -- B'100000'
        WHEN donor.donor_status_recur_overall = 35 THEN  8 -- B'001000'
        WHEN donor.donor_status_recur_overall = 45 THEN  4 -- B'000100'
        WHEN donor.donor_status_recur_overall = 55 THEN  2 -- B'000010'
        WHEN donor.donor_status_recur_overall = 65 THEN  1 -- B'000001'
        WHEN donor.donor_status_recur_overall = 95 THEN  0
        ELSE 0
      END
    ) as donor_status_recur_overall_bin,
    BIT_OR(
      CASE
        -- Bits are new (32), active (16), paused (8), failing (4), failed (2), cancelled (1)
        WHEN donor.donor_status_recur_month = 15 THEN 16 -- B'010000'
        WHEN donor.donor_status_recur_month = 25 THEN 32 -- B'100000'
        WHEN donor.donor_status_recur_month = 35 THEN  8 -- B'001000'
        WHEN donor.donor_status_recur_month = 45 THEN  4 -- B'000100'
        WHEN donor.donor_status_recur_month = 55 THEN  2 -- B'000010'
        WHEN donor.donor_status_recur_month = 65 THEN  1 -- B'000001'
        WHEN donor.donor_status_recur_month = 95 THEN  0
        ELSE 0
      END
    ) as donor_status_recur_month_bin,
    BIT_OR(
      CASE
        -- Bits are new (32), active (16), paused (8), failing (4), failed (2), cancelled (1)
        WHEN donor.donor_status_recur_year = 15 THEN 16 -- B'010000'
        WHEN donor.donor_status_recur_year = 25 THEN 32 -- B'100000'
        WHEN donor.donor_status_recur_year = 35 THEN  8 -- B'001000'
        WHEN donor.donor_status_recur_year = 45 THEN  4 -- B'000100'
        WHEN donor.donor_status_recur_year = 55 THEN  2 -- B'000010'
        WHEN donor.donor_status_recur_year = 65 THEN  1 -- B'000001'
        WHEN donor.donor_status_recur_year = 95 THEN  0
        ELSE 0
      END
    ) as donor_status_recur_year_bin,
    COALESCE(SUM(donor.all_funds_total_2019_2020), 0) as all_funds_total_2019_2020,
    COALESCE(SUM(donor.all_funds_total_2020_2021), 0) as all_funds_total_2020_2021,
    COALESCE(SUM(donor.all_funds_total_2021_2022), 0) as all_funds_total_2021_2022,
    COALESCE(SUM(donor.all_funds_total_2022_2023), 0) as all_funds_total_2022_2023,
    COALESCE(SUM(donor.all_funds_total_2023_2024), 0) as all_funds_total_2023_2024,
    COALESCE(SUM(donor.all_funds_total_2024_2025), 0) as all_funds_total_2024_2025,
    COALESCE(SUM(donor.all_funds_total_2025_2026), 0) as all_funds_total_2025_2026,
    COALESCE(SUM(donor.all_funds_total_2026_2027), 0) as all_funds_total_2026_2027
  FROM silverpop_update_world t
    INNER JOIN civicrm.civicrm_email e FORCE INDEX(UI_email) ON e.email = t.email
      AND e.is_primary = 1
    LEFT JOIN civicrm.wmf_donor donor ON donor.entity_id = e.contact_id
    LEFT JOIN silverpop_export_segment_change seg ON seg.contact_id = e.contact_id
    LEFT JOIN silverpop_export_otg_change otg ON otg.contact_id = e.contact_id
    -- Contacts who have given a Donor Advised Fund gift, faster to join this here.
    LEFT JOIN (
      SELECT DISTINCT c.contact_id
      FROM civicrm.civicrm_value_1_gift_data_7 gift
      INNER JOIN civicrm.civicrm_contribution c ON c.id = gift.entity_id
      WHERE gift.campaign = 'Donor Advised Fund'
        AND c.contribution_status_id = 1
        AND c.total_amount > 0
    ) daf_gift ON daf_gift.contact_id = e.contact_id
    # We need to be careful with this group by. We want the sum by email but we do not want
    # any other left joins that could be 1 to many & inflate the aggregates.
  GROUP BY e.email;

COMMIT;


-- Contacts with a double opt-in activity for an email, to join below rather than
-- doing a subquery for every row.
-- A few seconds
DROP TEMPORARY TABLE IF EXISTS double_opt_in_contact;
CREATE TEMPORARY TABLE double_opt_in_contact (
  contact_id INT UNSIGNED,
  email VARCHAR(255),
  PRIMARY KEY (contact_id, email)
) COLLATE 'utf8mb4_unicode_ci'
AS SELECT DISTINCT ac.contact_id, a.subject as email
FROM civicrm.civicrm_activity a
INNER JOIN civicrm.civicrm_activity_contact ac ON ac.activity_id = a.id
WHERE ac.record_type_id = @activityTargets
  AND a.activity_type_id = @doubleOptInType
  AND a.subject IS NOT NULL;

-- 46m rows affected (28 min 15.167 sec)
INSERT INTO silverpop_email_map (
  email,
  master_email_id,
  address_id,
  has_multiple_contacts,
  preferred_language,
  opted_out,
  opted_in,
  do_not_solicit,
  modified_date,
  sms_consent,
  double_opt_in_activity
)
  SELECT ex.email,
    -- Only correct for emails with a single contact, emails shared between contacts
    -- are updated with the details from the chosen contact below.
    MAX(ex.id) as master_email_id,
    MAX(ex.address_id) as address_id,
    MIN(ex.id) <> MAX(ex.id) as has_multiple_contacts,
    # Use MAX to prefer non-blank
    MAX(ex.preferred_language) as preferred_language,
    # Use MAX as any opted out IS opted out.
    MAX(ex.opted_out) as opted_out,
    # 0 if any contact said no, else 1 if any said yes, else NULL (no response).
    IF(MAX(ex.opted_in = 0), 0, MAX(ex.opted_in)) as opted_in,
    MAX(ex.do_not_solicit) as do_not_solicit,
    MAX(ex.modified_date) as modified_date,
    MAX(pc.opted_in) as sms_consent,
    # Use MAX as any contact sharing the email confirming it counts.
    MAX(doi.contact_id IS NOT NULL) as double_opt_in_activity
  FROM silverpop_export_staging ex
  INNER JOIN silverpop_export_stat stat
    ON ex.email = stat.email
  LEFT JOIN civicrm.civicrm_phone p ON ex.contact_id = p.contact_id
  LEFT JOIN civicrm.civicrm_phone_consent pc ON pc.phone_number = p.phone_numeric
  LEFT JOIN double_opt_in_contact doi ON doi.contact_id = ex.contact_id AND doi.email = ex.email
  GROUP BY ex.email;

DROP TEMPORARY TABLE double_opt_in_contact;

-- For emails shared between contacts, rank the contacts to pick the master contact by:
--   1. Individuals over Organizations
--   2. the latest OTG donation
--   3. the latest donation of any kind
--   4. the lowest contact id
-- Only a small fraction of emails are shared so this is much quicker than ranking all of them.
-- 1m rows affected (59.457 sec)
UPDATE silverpop_email_map map
INNER JOIN (
  SELECT email,
    MAX(IF(master_rank = 1, id, NULL)) as master_email_id,
    MAX(IF(address_rank = 1, address_id, NULL)) as address_id
  FROM (
    SELECT ex.email, ex.id, ex.address_id,
      ROW_NUMBER() OVER (
        PARTITION BY ex.email
        ORDER BY c.contact_type = 'Individual' DESC, donor.last_otg_donation_date DESC, donor.all_funds_last_donation_date DESC, ex.contact_id
      ) as master_rank,
      -- Same ranking for the address, but any address is preferred over none.
      ROW_NUMBER() OVER (
        PARTITION BY ex.email
        ORDER BY ex.address_id IS NULL, c.contact_type = 'Individual' DESC, donor.last_otg_donation_date DESC, donor.all_funds_last_donation_date DESC, ex.contact_id
      ) as address_rank
    FROM silverpop_email_map shared
    INNER JOIN silverpop_export_staging ex ON ex.email = shared.email
    LEFT JOIN civicrm.civicrm_contact c ON c.id = ex.contact_id
    LEFT JOIN civicrm.wmf_donor donor ON donor.entity_id = ex.contact_id
    WHERE shared.has_multiple_contacts = 1
  ) ranked
  WHERE master_rank = 1 OR address_rank = 1
  GROUP BY email
) best ON best.email = map.email
SET map.master_email_id = best.master_email_id,
  map.address_id = best.address_id;

-- Populate table for highest donation amount and date
BEGIN;
-- Delete recent rows from highest table (make way for updated version).
-- Query OK, 679293 rows affected (4.27 sec)
DELETE highest FROM silverpop_update_world t INNER JOIN silverpop_export_highest highest ON t.email = highest.email;
-- Add recent rows to highest export table
INSERT INTO silverpop_export_highest (
  email,
  highest_native_currency,
  highest_native_amount,
  highest_usd_amount,
  highest_donation_date
)
  SELECT
    email,
    original_currency,
    original_amount,
    total_amount,
    receive_date
  FROM (
    SELECT
      email,
      original_currency,
      original_amount,
      total_amount,
      receive_date,
      ROW_NUMBER() OVER (
        PARTITION BY email
        ORDER BY total_amount DESC, receive_date DESC
      ) as overall_rank
    FROM (
      -- Native amounts are only directly comparable within the same currency, so first
      -- find each email's biggest donation per currency (ties broken by most recent, since
      -- from the donor's perspective a repeated amount is still their "highest" donation),
      -- then pick the overall winner across currencies by USD-converted total_amount.
      SELECT
        e.email,
        ex.original_currency,
        ex.original_amount,
        ct.total_amount,
        ct.receive_date,
        ROW_NUMBER() OVER (
          PARTITION BY e.email, ex.original_currency
          ORDER BY ex.original_amount DESC, ct.receive_date DESC
        ) as currency_rank
      FROM silverpop_update_world t
        INNER JOIN silverpop_export_staging e ON t.email = e.email,
        civicrm.civicrm_contribution ct,
        civicrm.wmf_contribution_extra ex
      WHERE
        e.contact_id = ct.contact_id AND
        ex.entity_id = ct.id AND
        ct.receive_date IS NOT NULL AND
        ct.total_amount > 0 AND -- Refunds don't count
        ct.contribution_status_id = 1 -- 'Completed'
    ) currency_best
    WHERE currency_rank = 1
  ) overall_best
  WHERE overall_rank = 1;
COMMIT;

-- Populate table of QCD (Retirement Fund), stock donation and matched gift dates.
-- This is quite low volume and take < 1s per, so simplest just to recalculate every time.
-- Group by email so we can join in directly to view.
BEGIN;
DELETE FROM silverpop_mg_gift_date;

INSERT INTO silverpop_mg_gift_date (email, first_qcd_date, last_qcd_date)
SELECT
  email.email,
  MIN(c.receive_date) as first_qcd_date,
  MAX(c.receive_date) as last_qcd_date
FROM civicrm.civicrm_value_1_gift_data_7 gift
  INNER JOIN civicrm.civicrm_contribution c ON c.id = gift.entity_id
  INNER JOIN civicrm.civicrm_email email ON email.contact_id = c.contact_id AND email.is_primary = 1
WHERE gift.campaign = 'Retirement Fund'
  AND c.contribution_status_id = 1
  AND c.total_amount > 0
GROUP BY email.email;

INSERT INTO silverpop_mg_gift_date (email, last_stock_date)
SELECT
  email.email,
  MAX(c.receive_date) as last_stock_date
FROM civicrm.civicrm_contribution c
  INNER JOIN civicrm.civicrm_email email ON email.contact_id = c.contact_id AND email.is_primary = 1
WHERE c.payment_instrument_id = @stockInstrument
  AND c.contribution_status_id = 1
  AND c.total_amount > 0
GROUP BY email.email
ON DUPLICATE KEY UPDATE last_stock_date = VALUES(last_stock_date);

-- A donor's matched gifts are contributions that the donor is soft credited on.
INSERT INTO silverpop_mg_gift_date (email, last_matched_gift_date)
SELECT
  email.email,
  MAX(c.receive_date) as last_matched_gift_date
FROM civicrm.civicrm_contribution_soft soft
  INNER JOIN civicrm.civicrm_contribution c ON c.id = soft.contribution_id
  INNER JOIN civicrm.civicrm_email email ON email.contact_id = soft.contact_id AND email.is_primary = 1
WHERE soft.soft_credit_type_id = @matchedGiftType
  AND c.contribution_status_id = 1
  AND c.total_amount > 0
GROUP BY email.email
ON DUPLICATE KEY UPDATE last_matched_gift_date = VALUES(last_matched_gift_date);
COMMIT;

-- Pre-compute the contacts with a recent recurring upgrade/downgrade activity
-- (last 2 years) or upgrade-decline activity (last year).
-- This prevents doing a subquery for each row below before grouping,
-- which is one per contribution associated with each recur for contacts in update_world
-- This is very quick, so we don't need the joins to civicrm_email and update_world
-- Query OK, 22373 rows affected (1.460 sec)
DROP TEMPORARY TABLE IF EXISTS recurring_upgrade_activity_contact;
CREATE TEMPORARY TABLE recurring_upgrade_activity_contact (
  contact_id INT UNSIGNED PRIMARY KEY
) COLLATE 'utf8mb4_unicode_ci'
AS SELECT DISTINCT ac.contact_id
FROM civicrm.civicrm_activity a
INNER JOIN civicrm.civicrm_activity_contact ac ON ac.activity_id = a.id
WHERE (
    -- Either upgraded or downgraded in the last 2 years
    a.activity_type_id IN (@recurringUpgradeType, @recurringDowngradeType)
    AND a.activity_date_time > DATE_SUB(NOW(), INTERVAL 2 YEAR)
  ) OR (
    -- Or declined to upgrade in the past year
    a.activity_type_id = @recurringUpgradeTypeDecline
    AND a.activity_date_time > DATE_SUB(NOW(), INTERVAL 1 YEAR)
  );

BEGIN;
-- Delete recent rows from has_recur table (make way for updated version).
-- Query OK, 94904 rows affected (0.61 sec)
DELETE recur FROM silverpop_update_world t INNER JOIN silverpop_has_recur recur ON t.email = recur.email;
-- Add recent rows to has_recur table
-- 8min for all contacts
INSERT INTO silverpop_has_recur (
  email,
  foundation_has_recurred_donation,
  foundation_has_active_recurring_donation,
  foundation_recurring_first_donation_date,
  foundation_recurring_latest_donation_date,
  foundation_recurring_month_latest_donation_date,
  foundation_recurring_year_latest_donation_date,
  -- this is used to determine the most recent cancel reason (across both fund)
  -- to avoid targeting people who have cancelled for (e.g) financial reasons
  most_recent_cancel_date,
  foundation_recurring_active_count,
  foundation_recurring_latest_contribution_recur_id,
  recurring_has_upgrade_activity,
  paypal_direct_recurring
)
 SELECT email.email,
 1 as foundation_has_recurred_donation,
 MAX(IF(recur.contribution_status_id NOT IN(1,3,4), 1, 0)) as foundation_has_active_recurring_donation, -- Not Completed,Cancelled,Failed
 MIN(receive_date) as foundation_recurring_first_donation_date,
 MAX(receive_date) as foundation_recurring_latest_donation_date,
 MAX(CASE WHEN recur.frequency_unit = 'month' THEN receive_date END) as foundation_recurring_month_latest_donation_date,
 MAX(CASE WHEN recur.frequency_unit = 'year' THEN receive_date END) as foundation_recurring_year_latest_donation_date,
 MAX(recur.cancel_date) as most_recent_cancel_date,
 COUNT(DISTINCT CASE WHEN recur.contribution_status_id NOT IN(1,3,4) THEN recur.id END) as foundation_recurring_active_count, -- Not Completed,Cancelled,Failed
 -- latest active recur id if any, else latest overall recur id
 COALESCE(MAX(CASE WHEN recur.contribution_status_id NOT IN(1,3,4) THEN recur.id END), MAX(recur.id)) as foundation_recurring_latest_contribution_recur_id, -- Not Completed,Cancelled,Failed
 MAX(upgrade_activity.contact_id IS NOT NULL) as recurring_has_upgrade_activity,
 MAX(CASE WHEN recur.contribution_status_id NOT IN (1, 3, 4) -- Completed,Cancelled,Failed
   AND recur.payment_processor_id IN (@paypalProcessor, @paypal_ecProcessor)
 THEN 1 ELSE 0 END) as paypal_direct_recurring
 FROM
   civicrm.civicrm_contribution_recur recur
 LEFT JOIN civicrm.civicrm_contribution contributions
   ON recur.id = contributions.contribution_recur_id
   AND contributions.contribution_status_id = 1
   AND contributions.financial_type_id != 26
   AND contributions.total_amount > 0
 INNER JOIN civicrm.civicrm_email email ON recur.contact_id = email.contact_id AND is_primary = 1
 INNER JOIN silverpop_update_world t ON t.email = email.email
 LEFT JOIN recurring_upgrade_activity_contact upgrade_activity ON upgrade_activity.contact_id = recur.contact_id
 GROUP BY email;
COMMIT;

DROP TEMPORARY TABLE recurring_upgrade_activity_contact;

DELETE cancel FROM silverpop_update_world t INNER JOIN cancel_reason cancel ON t.email = cancel.email;
INSERT INTO cancel_reason
SELECT recur.email,
  -- this list is defined / hard-coded in WMFHook/QuickForm
  -- the use of MAX here is on the off change there are 2 cancel reasons
  -- on exactly the same date & for FULL GROUP BY compliance - but it does nothing really.
  MAX(
  CASE
    WHEN r.cancel_reason = 'Other And Unspecified' THEN 'other_and_unspecified'
    WHEN r.cancel_reason = 'Financial Reasons' THEN 'financial_reasons'
    WHEN r.cancel_reason = 'Duplicate recurring donation' THEN 'duplicate_recurring_donation'
    WHEN r.cancel_reason = 'Wikipedia content related complaint' THEN 'wikipedia_content_related_complaint'
    WHEN r.cancel_reason = 'Wikimedia Foundation related complaint' THEN 'wikimedia_foundation_related_complaint'
    WHEN r.cancel_reason = 'Lack of donation management tools' THEN 'lack_of_donation_management_tools'
    WHEN r.cancel_reason = 'Matching Gift' THEN 'matching_gift'
    WHEN r.cancel_reason = 'Unintended recurring donation' THEN 'unintended_recurring_donation'
    WHEN r.cancel_reason = 'Chapter' THEN 'chapter'
    WHEN r.cancel_reason = 'Update' THEN 'update'
    WHEN r.cancel_reason = 'Frequency' THEN 'frequency'
    ELSE 'not_communicated_lapsed'
  END) as most_recent_cancel_reason
FROM silverpop_has_recur recur
INNER JOIN civicrm.civicrm_email e
  ON e.email = recur.email AND is_primary = 1
INNER JOIN silverpop_update_world t ON t.email = e.email
INNER JOIN civicrm.civicrm_contribution_recur r
  ON r.contact_id = e.contact_id AND cancel_date IS NOT NULL
WHERE most_recent_cancel_date > DATE_SUB(foundation_recurring_latest_donation_date, INTERVAL 6 WEEK)
  AND most_recent_cancel_date = r.cancel_date
-- DR were not entering this in a curated way before June / July 2024
-- so any data before that is likely inaccurate - it is probably easier
-- to leave out for now & add more in if stakeholders confirm they want more.
  AND r.cancel_date > '2024-06-01'
GROUP BY recur.email;

-- Native amount totals & counts for all donations (OTG & recurring) in the calendar year
-- of each email's overall latest donation, for use in the latest table below.
-- The total only includes donations in the currency of the most recent donation row
-- (only ~14k donors donate in two currencies each year); the count includes all currencies.
-- This will always match both_funds_latest_currency and will be used in combination.
-- 2m45s for 600k contacts
DROP TEMPORARY TABLE IF EXISTS silverpop_latest_cy_total;
CREATE TEMPORARY TABLE silverpop_latest_cy_total (
  email VARCHAR(255) PRIMARY KEY,
  native_total DECIMAL(20, 2),
  donation_count INT UNSIGNED
) COLLATE 'utf8mb4_unicode_ci'
AS SELECT
  year_donation.email,
  SUM(IF(year_donation.original_currency = year_donation.latest_currency, year_donation.original_amount, 0)) as native_total,
  COUNT(*) as donation_count
FROM (
  SELECT
    t.email,
    extra.original_currency,
    extra.original_amount,
    FIRST_VALUE(extra.original_currency) OVER (
      PARTITION BY t.email
      ORDER BY c.receive_date DESC, c.id DESC
    ) as latest_currency
  FROM silverpop_update_world t
    INNER JOIN silverpop_export_stat export ON t.email = export.email
    INNER JOIN civicrm.civicrm_email email ON email.email = export.email AND email.is_primary = 1
    INNER JOIN civicrm.civicrm_contribution c ON c.contact_id = email.contact_id
      AND c.contribution_status_id = 1
      AND c.total_amount > 0
      AND c.receive_date >= MAKEDATE(YEAR(export.all_funds_latest_donation_date), 1)
      AND c.receive_date < MAKEDATE(YEAR(export.all_funds_latest_donation_date) + 1, 1)
    INNER JOIN civicrm.wmf_contribution_extra extra ON extra.entity_id = c.id
      AND extra.original_currency IS NOT NULL
) year_donation
GROUP BY year_donation.email;

-- Find the latest OTG and recurring donation info for each email address.
-- Run after silverpop_has_recur is populated above so we can match the recurring
-- donation against its already-computed foundation_recurring_latest_donation_date.
-- ~1m with 400k contacts
BEGIN;
-- Delete recent rows from latest table (make way for updated version).
DELETE latest FROM silverpop_update_world t INNER JOIN silverpop_export_latest latest ON t.email = latest.email;
-- Add recent rows to latest export table
INSERT INTO silverpop_export_latest (
   email,
   latest_currency,
   latest_currency_symbol,
   latest_native_amount,
   latest_donation_source,
   recurring_latest_currency,
   recurring_latest_currency_symbol,
   recurring_latest_native_amount,
   recurring_latest_donation_source,
   latest_cy_native_total,
   latest_cy_count,
   latest_is_endowment
)
  SELECT
    t.email,
    MAX(extra.original_currency) as latest_currency,
    MAX(cur.symbol) as latest_currency_symbol,
    MAX(extra.original_amount) as latest_native_amount,
    MAX(gift.channel)  as latest_donation_source,
    MAX(recur_extra.original_currency) as recurring_latest_currency,
    MAX(recur_cur.symbol) as recurring_latest_currency_symbol,
    MAX(recur_extra.original_amount) as recurring_latest_native_amount,
    MAX(recur_gift.channel) as recurring_latest_donation_source,
    MAX(year_total.native_total) as latest_cy_native_total,
    MAX(year_total.donation_count) as latest_cy_count,
    MAX(c.financial_type_id = 26) as latest_is_endowment
  FROM silverpop_update_world t
    INNER JOIN silverpop_export_stat export ON t.email = export.email
    LEFT JOIN civicrm.civicrm_email email ON email.email = export.email AND email.is_primary = 1
    -- Most recent OTG (non-recurring) donation, matched to the precomputed OTG date.
    LEFT JOIN civicrm.civicrm_contribution c ON c.contact_id = email.contact_id
      AND c.receive_date = export.all_funds_latest_otg_donation_date
      AND c.contribution_status_id = 1
      AND c.total_amount > 0
      AND c.contribution_recur_id IS NULL
    LEFT JOIN civicrm.civicrm_value_1_gift_data_7 gift ON gift.entity_id = c.id
    LEFT JOIN civicrm.wmf_contribution_extra extra ON extra.entity_id = c.id
    LEFT JOIN civicrm.civicrm_currency cur ON cur.name = extra.original_currency
    -- Recurring using foundation_recurring_latest_donation_date
    LEFT JOIN silverpop_has_recur hr ON hr.email = t.email
    LEFT JOIN civicrm.civicrm_contribution recur_c ON recur_c.contact_id = email.contact_id
      AND recur_c.contribution_recur_id IS NOT NULL
      AND recur_c.contribution_status_id = 1
      AND recur_c.financial_type_id != 26 -- Endowment; excluded to match foundation_recurring_latest_donation_date
      AND recur_c.total_amount > 0
      AND recur_c.receive_date = hr.foundation_recurring_latest_donation_date
    LEFT JOIN civicrm.civicrm_value_1_gift_data_7 recur_gift ON recur_gift.entity_id = recur_c.id
    LEFT JOIN civicrm.wmf_contribution_extra recur_extra ON recur_extra.entity_id = recur_c.id
    LEFT JOIN civicrm.civicrm_currency recur_cur ON recur_cur.name = recur_extra.original_currency
    LEFT JOIN silverpop_latest_cy_total year_total ON year_total.email = t.email
    GROUP BY t.email;
COMMIT;
DROP TEMPORARY TABLE silverpop_latest_cy_total;

BEGIN;
-- Delete recent rows from silverpop_latest_direct_mail table (make way for updated version).
DELETE dm FROM silverpop_update_world t INNER JOIN silverpop_latest_direct_mail dm ON t.email = dm.email;
-- Add recent rows to silverpop_latest_direct_mail table
-- 180618 rows in set (6.489 sec) for all contacts
INSERT INTO silverpop_latest_direct_mail (
    email,
    appeal
)
SELECT
    latest_activity.email,
    dm.direct_mail_appeal
FROM (
         SELECT
             ROW_NUMBER() OVER (
                PARTITION BY email.email
                ORDER BY a.activity_date_time DESC
             ) as rank,
             a.activity_date_time,
             a.id as activity_id,
             email.email as email
         FROM civicrm.civicrm_activity a
         INNER JOIN civicrm.civicrm_activity_contact ac ON a.id = ac.activity_id
         INNER JOIN civicrm.civicrm_email email ON ac.contact_id = email.contact_id AND is_primary = 1
         INNER JOIN silverpop_update_world t ON t.email = email.email
         WHERE ac.record_type_id = @activityTargets
           AND a.status_id = 2 -- Completed
           AND a.activity_type_id = @directMailType
           AND a.activity_date_time > DATE_SUB(NOW(), INTERVAL 1 YEAR)
     ) latest_activity
INNER JOIN civicrm.civicrm_value_direct_mail_data dm ON latest_activity.activity_id = dm.entity_id
WHERE latest_activity.rank = 1;
COMMIT;

BEGIN;
-- Delete recent rows from silverpop_export_leadgen table (make way for updated version).
DELETE lg FROM silverpop_update_world t INNER JOIN silverpop_export_leadgen lg ON t.email = lg.email;
-- Add recent rows to silverpop_export_leadgen table: the contact's most recent completed
-- Lead Generation Signup activity date and the source on that specific activity
INSERT INTO silverpop_export_leadgen (
    email,
    leadgen_submit_date,
    leadgen_source
)
SELECT
    email.email,
    MAX(a.activity_date_time) as leadgen_submit_date,
    NULLIF(SUBSTRING_INDEX(
        MAX(CONCAT(a.activity_date_time, '|', COALESCE(src.source, ''))),
        '|', -1), '') as leadgen_source
FROM civicrm.civicrm_activity a
INNER JOIN civicrm.civicrm_activity_contact ac ON a.id = ac.activity_id AND ac.record_type_id = @activityTargets
INNER JOIN civicrm.civicrm_email email ON ac.contact_id = email.contact_id AND email.is_primary = 1
INNER JOIN silverpop_update_world t ON t.email = email.email
LEFT JOIN civicrm.civicrm_value_source src ON src.entity_id = a.id
WHERE a.status_id = 2 -- Completed
  AND a.activity_type_id = @leadGenSignupType
GROUP BY email.email;
COMMIT;

BEGIN;
-- Delete recent rows from silverpop_export_sms_optin table (make way for updated version).
DELETE so FROM silverpop_update_world t INNER JOIN silverpop_export_sms_optin so ON t.email = so.email;
-- Add recent rows to silverpop_export_sms_optin table: the contact's most recent completed
-- SMS Consent Given activity date where the consent source was the donation form
INSERT INTO silverpop_export_sms_optin (
    email,
    sms_donateform_optin_date
)
SELECT
    email.email,
    MAX(a.activity_date_time) as sms_donateform_optin_date
FROM civicrm.civicrm_activity a
INNER JOIN civicrm.civicrm_activity_contact ac ON a.id = ac.activity_id AND ac.record_type_id = @activitySource
INNER JOIN civicrm.civicrm_email email ON ac.contact_id = email.contact_id AND email.is_primary = 1
INNER JOIN silverpop_update_world t ON t.email = email.email
INNER JOIN civicrm.civicrm_value_sms_consent_52 sms_consent ON sms_consent.entity_id = a.id
WHERE a.status_id = 2 -- Completed
  AND a.activity_type_id = @smsConsentGivenType
  AND sms_consent.consent_source_485 = @consentSourceDonationForm
GROUP BY email.email;
COMMIT;

BEGIN;
-- Delete recent rows from export table (make way for updated version).
-- Query OK, 653187 rows affected (10.02 sec)
DELETE export FROM silverpop_update_world t INNER JOIN silverpop_export export ON t.email = export.email;

-- Delete any rows that have been removed from the silverpop_export_staging table.
-- rows would only ever have been added to this table based on them being in
-- the staging export table so clearing them out, when gone, makes sense.
DELETE export FROM silverpop_export export
  LEFT JOIN silverpop_export_staging s ON s.id = export.id WHERE s.id IS NULL;

-- Delete rows where based on the id having a recently modified date.
-- If the email changed from one email to another the email based delete will not pick it up.
-- Query OK, 161272 rows affected (5.93 sec)
DELETE export FROM silverpop_export_staging t INNER JOIN silverpop_export export ON t.id = export.id
WHERE t.modified_date BETWEEN @startDate AND @endDate;

-- Delete rows based on contact_id having a recently modified_date
-- This addresses the situation where the primary email of the contact has changed
-- and there may be a row associated with the old contact_id.
-- Query OK, 2017 rows affected (1.32 sec)
DELETE export FROM silverpop_export_staging t INNER JOIN silverpop_export export ON t.contact_id = export.contact_id
WHERE t.modified_date BETWEEN @startDate AND @endDate;

-- Move the data from the staging table into the persistent one
-- Query OK, 653187 rows affected (50.32 sec)
INSERT INTO silverpop_export (
  id,modified_date, contact_id,contact_hash,first_name,last_name,preferred_language,
  email, opted_in, do_not_solicit, opted_out, sms_consent, double_opt_in_activity,
  employer_id, employer_name,
  -- has recurred isn't really used now - I'm just a bit reluctant to remove it in case they want it back.
  foundation_has_recurred_donation,
  foundation_has_active_recurring_donation,
  foundation_recurring_first_donation_date,
  foundation_recurring_latest_donation_date,
  foundation_recurring_month_latest_donation_date,
  foundation_recurring_year_latest_donation_date,
  foundation_recurring_latest_cancel_date,
  foundation_recurring_active_count,
  recurring_has_upgrade_activity,
  foundation_recurring_latest_contribution_recur_id,
  highest_usd_amount,highest_native_amount,
  highest_native_currency,highest_donation_date,all_funds_lifetime_usd_total,donation_count,
  all_funds_latest_donation_date,all_funds_latest_otg_donation_date,latest_currency,latest_currency_symbol,latest_native_amount,
  foundation_first_donation_date,
  all_funds_first_donation_date,
  first_donation_usd,
  first_donation_was_recur,
  last_recurring_amount_change,
  last_recurring_amount_change_date,
  last_otg_amount_change,
  last_otg_amount_change_date,
  city,country,state,postal_code,
  donor_segment_id, donor_segment_overall, previous_segment, previous_segment_change_date, daf_contact_id,
  years_consecutive, donor_status_bin, donor_status_otg_bin, donor_status_overall_bin,
  donor_status_recur_overall_bin, donor_status_recur_month_bin, donor_status_recur_year_bin,
  endowment_first_donation_date,
  endowment_number_donations,
  all_funds_total_2019_2020,
  all_funds_total_2020_2021,
  all_funds_total_2021_2022,
  all_funds_total_2022_2023,
  all_funds_total_2023_2024,
  all_funds_total_2024_2025,
  all_funds_total_2025_2026,
  all_funds_total_2026_2027,
  is_eligible_for_donor_portal
)
SELECT ex.id, dedupe_table.modified_date, ex.contact_id,ex.contact_hash,ex.first_name,ex.last_name,
  -- get the one associated with the master email, failing that 'any'
  COALESCE(ex.preferred_language, dedupe_table.preferred_language) as preferred_language,
  ex.email, dedupe_table.opted_in, dedupe_table.do_not_solicit, dedupe_table.opted_out, dedupe_table.sms_consent, dedupe_table.double_opt_in_activity,
  ex.employer_id, ex.employer_name,
  foundation_has_recurred_donation,
  foundation_has_active_recurring_donation,
  foundation_recurring_first_donation_date,
  foundation_recurring_latest_donation_date,
  foundation_recurring_month_latest_donation_date,
  foundation_recurring_year_latest_donation_date,
  recur.most_recent_cancel_date as foundation_recurring_latest_cancel_date,
  foundation_recurring_active_count,
  recurring_has_upgrade_activity,
  foundation_recurring_latest_contribution_recur_id,
  COALESCE(hg.highest_usd_amount, 0) as highest_usd_amount,
  COALESCE(hg.highest_native_amount, 0) as highest_native_amount,
  COALESCE(hg.highest_native_currency, '') as highest_native_currency,
  hg.highest_donation_date as highest_donation_date,
  COALESCE(all_funds_lifetime_usd_total, 0) as all_funds_lifetime_usd_total,
  COALESCE(foundation_donation_count, 0) as foundation_donation_count,
  stats.all_funds_latest_donation_date as all_funds_latest_donation_date,
  stats.all_funds_latest_otg_donation_date as all_funds_latest_otg_donation_date,
  lt.latest_currency as latest_currency,
  lt.latest_currency_symbol as latest_currency_symbol,
  COALESCE(lt.latest_native_amount, 0) as latest_native_amount,
  foundation_first_donation_date,
  all_funds_first_donation_date,
  first_donation_usd,
  first_donation_was_recur,
  last_recurring_amount_change,
  last_recurring_amount_change_date,
  last_otg_amount_change,
  last_otg_amount_change_date,
  addr.city,COALESCE(addr.country, ex.country) as country,addr.state,addr.postal_code,
  stats.donor_segment_id, stats.donor_segment_overall, stats.previous_segment, stats.previous_segment_change_date, stats.daf_contact_id,
  stats.years_consecutive, stats.donor_status_bin, stats.donor_status_otg_bin, stats.donor_status_overall_bin,
  stats.donor_status_recur_overall_bin, stats.donor_status_recur_month_bin, stats.donor_status_recur_year_bin,
  endowment_first_donation_date,
  endowment_number_donations,
  stats.all_funds_total_2019_2020,
  stats.all_funds_total_2020_2021,
  stats.all_funds_total_2021_2022,
  stats.all_funds_total_2022_2023,
  stats.all_funds_total_2023_2024,
  stats.all_funds_total_2024_2025,
  stats.all_funds_total_2025_2026,
  stats.all_funds_total_2026_2027,
   -- is eligible for donor portal if segment not major or mid value plus / mid value, lang english, no recurring with gateway = paypal or paypal_ec
   IF((stats.donor_segment_overall > 300 AND stats.donor_segment_overall <> 990)
      AND SUBSTRING(COALESCE(ex.preferred_language, dedupe_table.preferred_language), 1, 2) = 'en'
      AND IFNULL(recur.paypal_direct_recurring, 0) = 0, 1, 0) as is_eligible_for_donor_portal
FROM silverpop_update_world t
INNER JOIN silverpop_export_staging ex ON t.email = ex.email
INNER JOIN silverpop_email_map dedupe_table ON ex.id = dedupe_table.master_email_id
INNER JOIN silverpop_export_stat stats ON stats.email = dedupe_table.email
LEFT JOIN silverpop_has_recur recur ON recur.email = dedupe_table.email
LEFT JOIN silverpop_export_latest lt ON ex.email = lt.email
LEFT JOIN silverpop_export_highest hg ON ex.email = hg.email
LEFT JOIN silverpop_export_staging addr ON dedupe_table.address_id = addr.address_id
ON DUPLICATE KEY UPDATE silverpop_export.id=ex.id;

-- Delete rows then recreate so we don't include people we're deleting from the main table.
DELETE FROM silverpop_export_checksum_email;

-- Move the data from the staging table into the persistent one
-- Query OK, 28373047 rows in set (31.883 sec)
INSERT INTO silverpop_export_checksum_email (
  email,
  checksum
)
SELECT
    email,
    CONCAT(MD5(CONCAT(contact_hash, '_', contact_id, '_', UNIX_TIMESTAMP(), '_', '1440')),"_",UNIX_TIMESTAMP(),"_","1440")
FROM
    silverpop_export
COMMIT;

-- create preference_tags table. Currently, this is basically instant
-- with only a few hundred tagged contacts so drop & create
-- for simplicity.
-- Query OK, 325 rows affected (0.014 sec)
DROP TABLE IF EXISTS preference_tags;

CREATE TABLE preference_tags
(email VARCHAR(64) NOT NULL, INDEX(email), preference_tags VARCHAR(258))
ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
SELECT email, GROUP_CONCAT(DISTINCT TRIM(REPLACE(tag.label, 'Preference: ', '')) SEPARATOR ';') as preference_tags
FROM civicrm.civicrm_entity_tag e
  INNER JOIN civicrm.civicrm_tag tag
    ON e.tag_id = tag.id
    AND tag.label LIKE 'Preference: %'
    AND tag.used_for = 'civicrm_contact'
  INNER JOIN civicrm.civicrm_email email
    ON email.contact_id = e.entity_id
    AND email.is_primary = 1
GROUP BY email.email;

-- Resolve prospect option values to their labels to join later.
-- Only tens of thousands of contacts, so very fast.
DROP TABLE IF EXISTS silverpop_prospect;

CREATE TABLE silverpop_prospect
(email VARCHAR(255) NOT NULL, PRIMARY KEY (email), pg_stage VARCHAR(255) NOT NULL, relationship_manager VARCHAR(255) NOT NULL, exceptional_upgrade_prospect TINYINT NOT NULL)
ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
SELECT email.email,
  MAX(COALESCE(pg_stage_option.label, '')) as pg_stage,
  MAX(COALESCE(relationship_manager_option.label, '')) as relationship_manager,
  MAX(COALESCE(prospect.exceptional_upgrade_prospect, 0)) as exceptional_upgrade_prospect
FROM civicrm.civicrm_value_1_prospect_5 prospect
  INNER JOIN civicrm.civicrm_email email
    ON email.contact_id = prospect.entity_id AND email.is_primary = 1
  LEFT JOIN civicrm.civicrm_option_value pg_stage_option
    ON pg_stage_option.value = prospect.pg_stage_177
    AND pg_stage_option.option_group_id = @pgStageOptionGroup
  LEFT JOIN civicrm.civicrm_option_value relationship_manager_option
    ON relationship_manager_option.value = prospect.relationship_manager_284
    AND relationship_manager_option.option_group_id = @relationshipManagerOptionGroup
WHERE prospect.pg_stage_177 IS NOT NULL OR prospect.relationship_manager_284 IS NOT NULL OR prospect.exceptional_upgrade_prospect = 1
GROUP BY email.email;

-- Emails of contacts in the Wikipedia Legacy Society:
-- those with a confirmed Planned Giving commitment activity with a commitment date.
-- Only hundreds, very quick.
DROP TABLE IF EXISTS silverpop_legacy_society;

CREATE TABLE silverpop_legacy_society
(email VARCHAR(255) NOT NULL, PRIMARY KEY (email))
ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
SELECT DISTINCT email.email
FROM civicrm.civicrm_value_pg_commitment_25 commitment
  INNER JOIN civicrm.civicrm_activity activity
    ON activity.id = commitment.entity_id
    AND activity.activity_type_id = @pgCommitmentType
  INNER JOIN civicrm.civicrm_activity_contact activity_contact
    ON activity_contact.activity_id = activity.id
    AND activity_contact.record_type_id = @activityTargets
  INNER JOIN civicrm.civicrm_email email
    ON email.contact_id = activity_contact.contact_id AND email.is_primary = 1
WHERE commitment.commitment_confirmed__298 = 1
  AND commitment.commitment_confirmation_date_299 IS NOT NULL;

-- Create a nice view to export from
-- There are two possibilities for limiting this view to only include newly modified contacts
-- add a where statement or join on an already-limited table.
--
-- For the former I worry there could be timing integrity issues - this is true to the silverpop_export
-- table at the time it was last updated. But if the next silverpop started the
-- data in the silverpop_update_world table could be out of sync - ie if it had been
-- recreated for the following day.
--
-- So I want to add a where statement to the view and the where statement has to depend on a variable.
-- But since SQL doesn't let you create a view using a variable,
-- I have to do an 'eval'-style trick to create the view, concatting the create view statement
-- together with the value of the variable baked into it, then executing that statement.
--
-- In order to include the parameter this method is being used
-- https://stackoverflow.com/questions/11580134/prepare-statemnt-using-concat-in-mysql-giving-error

-- Query OK, 0 rows affected (0.00 sec)
CREATE OR REPLACE VIEW silverpop_export_view_full AS
  SELECT
    e.contact_id ContactID,
    c.email_greeting_display as email_greeting,
    e.contact_hash,
    e.email,
    IFNULL(e.first_name, '') firstname,
    IFNULL(e.last_name, '') lastname,
    COALESCE(pt.preference_tags, '') as preferences_tags,
    CASE
      WHEN gender_id =1 THEN 'Female'
      WHEN gender_id =2 THEN 'Male'
      WHEN gender_id =3 THEN 'Transgender'
      ELSE ''
    END as gender,
    IFNULL(country, 'XX') country,
    state,
    postal_code,
    opted_in,
    do_not_solicit, -- Only used in MediaWiki export, not Silverpop
    opted_out, sms_consent,
    IF(e.double_opt_in_activity = 1, 'Yes', 'No') AS double_opt_in_activity,
    e.employer_name,
    e.employer_id,
    SUBSTRING(e.preferred_language, 1, 2) IsoLang,
    COALESCE(donor_segment_id, 1000) as donor_segment_id,
    COALESCE(donor_segment_overall, 990) as donor_segment_overall,
    COALESCE(previous_segment, '') as previous_segment,
    IFNULL(DATE_FORMAT(previous_segment_change_date, '%m/%d/%Y'), '') as previous_segment_change_date,
    COALESCE(daf_contact_id, '') as daf_contact_id,
    COALESCE(years_consecutive, 0) as years_consecutive,
    donor_status_id,
    donor_status_otg,
    donor_status_overall,
    donor_status_recur_overall,
    donor_status_recur_month,
    donor_status_recur_year,
    CASE WHEN opted_in IS NULL THEN '' ELSE IF(opted_in,'Yes','No') END AS latest_optin_response,
    IFNULL(DATE_FORMAT(birth_date, '%m/%d/%Y'), '') TS_birth_date,
    COALESCE(charitable_contributions_decile, '') as TS_charitable_contributions_decile,
    COALESCE(disc_income_decile, '') as TS_disc_income_decile,
    CASE
      WHEN estimated_net_worth_144 = '1' THEN'$20 Million +'
      WHEN estimated_net_worth_144 = '2' THEN '$10 Million - $19.99 Million'
      WHEN estimated_net_worth_144 = '3' THEN '$5 Million - $9.99 Million'
      WHEN estimated_net_worth_144 = '4' THEN '$2 Million - $4.99 Million'
      WHEN estimated_net_worth_144 = '5' THEN '$1 Million - $1.99 Million'
      WHEN estimated_net_worth_144 = '6' THEN '$500,000 - $999,999'
      WHEN estimated_net_worth_144 = '7' THEN '>$5B'
      WHEN estimated_net_worth_144 = '8' THEN '>$1B'
      WHEN estimated_net_worth_144 = '9' THEN '>$10B'
      WHEN estimated_net_worth_144 = '10' THEN '$100 Million +'
      WHEN estimated_net_worth_144 = 'A' THEN 'Below $25,000'
      WHEN estimated_net_worth_144 = 'B' THEN '$25,000 - $49,999'
      WHEN estimated_net_worth_144 = 'C' THEN '$50,000 - $74,999'
      WHEN estimated_net_worth_144 = 'D' THEN '$75,000 - $99,999'
      WHEN estimated_net_worth_144 = 'E' THEN '$150,000 - $199,999'
      WHEN estimated_net_worth_144 = 'F' THEN '$150,000 - $199,999'
      WHEN estimated_net_worth_144 = 'G' THEN '$200,000 - $249,999'
      WHEN estimated_net_worth_144 = 'H' THEN '$250,000 - $499,999'
      WHEN estimated_net_worth_144 = 'I' THEN '$500,000 - $749,999'
      WHEN estimated_net_worth_144 = 'J' THEN '$750,000 - $999,999'
      WHEN estimated_net_worth_144 = 'K' THEN '$1,000,000 - $2,499,999'
      WHEN estimated_net_worth_144 = 'L' THEN '$2,500,000 - $4,999,999'
      WHEN estimated_net_worth_144 = 'M' THEN '$5,000,000 - $9,999,999'
      WHEN estimated_net_worth_144 = 'N' THEN 'Above $10,000,000'
      ELSE ''
    END as TS_estimated_net_worth,
    CASE
      WHEN family_composition_173 = '1' THEN 'Single'
      WHEN family_composition_173 = '2' THEN 'Single with Children'
      WHEN family_composition_173 = '3' THEN 'Couple'
      WHEN family_composition_173 = '4' THEN 'Couple with children'
      WHEN family_composition_173 = '5' THEN 'Multiple Generations'
      WHEN family_composition_173 = '6' THEN 'Multiple Surnames (3+)'
      WHEN family_composition_173 = '7' THEN 'Other'
      ELSE ''
    END as TS_family_composition,
    CASE
      WHEN income_range = 'a' THEN 'Below $30,000'
      WHEN income_range = 'b' THEN '$30,000 - $39,999'
      WHEN income_range = 'c' THEN '$40,000 - $49,999'
      WHEN income_range = 'd' THEN '$50,000 - $59,999'
      WHEN income_range = 'e' THEN '$60,000 - $74,999'
      WHEN income_range = 'f' THEN '$75,000 - $99,999'
      WHEN income_range = 'g' THEN '$100,000 - $124,999'
      WHEN income_range = 'h' THEN '$125,000 - $149,999'
      WHEN income_range = 'i' THEN '$150,000 - $199,999'
      WHEN income_range = 'j' THEN '$200,000 - $249,999'
      WHEN income_range = 'k' THEN '$250,000 - $299,999'
      WHEN income_range = 'l' THEN '$300,000 - $499,999'
      WHEN income_range = 'm' THEN 'Above $500,000'
      ELSE ''
    END as TS_income_range,
    CASE
      WHEN occupation_175 = '1' THEN 'Professional/Technical'
      WHEN occupation_175 = '2' THEN 'Upper Management/Executive'
      WHEN occupation_175 = '3' THEN 'Sales/Service'
      WHEN occupation_175 = '4' THEN 'Office/Clerical'
      WHEN occupation_175 = '5' THEN 'Skilled Trade'
      WHEN occupation_175 = '6' THEN 'Retired'
      WHEN occupation_175 = '7' THEN 'Administrative/Management'
      WHEN occupation_175 = '8' THEN 'Self Employed'
      WHEN occupation_175 = '9' THEN 'Military'
      WHEN occupation_175 = '10' THEN 'Farming/Agriculture'
      WHEN occupation_175 = '11' THEN 'Medical/Health Services'
      WHEN occupation_175 = '12' THEN 'Financial Services'
      WHEN occupation_175 = '13' THEN 'Teacher/Educator'
      WHEN occupation_175 = '14' THEN 'Legal Services'
      WHEN occupation_175 = '15' THEN 'Religious'
      ELSE ''
    END as TS_occupation,
    COALESCE(prospect.pg_stage, '') as pg_stage,
    COALESCE(prospect.relationship_manager, '') as relationship_manager,
    IF(COALESCE(prospect.exceptional_upgrade_prospect, 0) = 1, 'Yes', 'No') as exceptional_upgrade_prospect,
    IF(legacy_society.email IS NOT NULL, 'Yes', 'No') as wikipedia_legacy_society,
    '' as dataaxle_is_grandparent,
    dm.appeal as direct_mail_latest_appeal,
    IFNULL(DATE_FORMAT(lg.leadgen_submit_date, '%m/%d/%Y'), '') as leadgen_submit_date,
    COALESCE(lg.leadgen_source, '') as leadgen_source,
    IFNULL(DATE_FORMAT(sms_optin.sms_donateform_optin_date, '%m/%d/%Y'), '') as sms_donateform_optin_date,
    -- These 2 fields have been coalesced further up so we know they have a value. Addition at this point is cheap.
    (donation_count + endowment_number_donations) as both_funds_donation_count,
    IFNULL(DATE_FORMAT(all_funds_first_donation_date, '%m/%d/%Y'), '') as both_funds_first_donation_date,
    COALESCE(first_donation_usd, 0) as first_donation_usd,
    IF(first_donation_was_recur = 1, 'Yes', 'No') as first_donation_was_recur,
    COALESCE(last_recurring_amount_change, '') as last_recurring_amount_change,
    IFNULL(DATE_FORMAT(last_recurring_amount_change_date, '%m/%d/%Y'), '') as last_recurring_amount_change_date,
    COALESCE(last_otg_amount_change, '') as last_otg_amount_change,
    IFNULL(DATE_FORMAT(last_otg_amount_change_date, '%m/%d/%Y'), '') as last_otg_amount_change_date,
    IFNULL(DATE_FORMAT(highest_donation_date, '%m/%d/%Y'), '') as both_funds_highest_donation_date,
    highest_native_amount as both_funds_highest_native_amount,
    highest_native_currency as both_funds_highest_native_currency,
    highest_usd_amount as both_funds_highest_usd_amount,
    IFNULL(DATE_FORMAT(endowment_first_donation_date, '%m/%d/%Y'), '') as endowment_first_donation_date,
    endowment_number_donations as endowment_donation_count,
    IFNULL(DATE_FORMAT(mggd.first_qcd_date, '%m/%d/%Y'), '') as first_qcd_date,
    IFNULL(DATE_FORMAT(mggd.last_qcd_date, '%m/%d/%Y'), '') as last_qcd_date,
    IFNULL(DATE_FORMAT(mggd.last_stock_date, '%m/%d/%Y'), '') as last_stock_date,
    IFNULL(DATE_FORMAT(mggd.last_matched_gift_date, '%m/%d/%Y'), '') as last_matched_gift_date,
    donation_count as AF_donation_count,
    IFNULL(DATE_FORMAT(foundation_first_donation_date, '%m/%d/%Y'), '') as AF_first_donation_date,
    IFNULL(DATE_FORMAT(all_funds_latest_donation_date, '%m/%d/%Y'), '') as both_funds_overall_latest_donation_date,
    IFNULL(DATE_FORMAT(all_funds_latest_otg_donation_date, '%m/%d/%Y'), '') as both_funds_latest_donation_date,
    COALESCE(latest.latest_native_amount, 0) as both_funds_latest_native_amount,
    all_funds_lifetime_usd_total as both_funds_lifetime_usd_total,
    COALESCE(latest.latest_currency, '') as both_funds_latest_currency,
    COALESCE(latest.latest_currency_symbol, '') as both_funds_latest_currency_symbol,
    IF(COALESCE(latest.latest_is_endowment, 0) = 1, 'Yes', 'No') as both_funds_latest_donation_is_endowment,
    CASE WHEN all_funds_latest_donation_date = all_funds_latest_otg_donation_date
      THEN COALESCE(latest.latest_currency, '') ELSE COALESCE(latest.recurring_latest_currency, '') END as both_funds_overall_latest_currency,
    CASE WHEN all_funds_latest_donation_date = all_funds_latest_otg_donation_date
      THEN COALESCE(latest.latest_currency_symbol, '') ELSE COALESCE(latest.recurring_latest_currency_symbol, '') END as both_funds_overall_latest_currency_symbol,
    CASE WHEN all_funds_latest_donation_date = all_funds_latest_otg_donation_date
      THEN COALESCE(latest.latest_native_amount, 0) ELSE COALESCE(latest.recurring_latest_native_amount, 0) END as both_funds_overall_latest_native_amount,
    CASE WHEN all_funds_latest_donation_date = all_funds_latest_otg_donation_date
      THEN COALESCE(latest.latest_donation_source, '') ELSE COALESCE(latest.recurring_latest_donation_source, '') END as both_funds_overall_latest_donation_source,
    COALESCE(latest.latest_cy_native_total, 0) as both_funds_overall_latest_cy_native_total,
    COALESCE(latest.latest_cy_count, 0) as both_funds_overall_latest_cy_count,
    IF(foundation_has_recurred_donation, 'Yes', 'No') as AF_has_recurred_donation,
    IF(foundation_has_active_recurring_donation, 'Yes', 'No') as AF_has_active_recurring_donation,
    IFNULL(DATE_FORMAT(foundation_recurring_first_donation_date, '%m/%d/%Y'), '') as AF_recurring_first_donation_date,
    IFNULL(DATE_FORMAT(foundation_recurring_latest_donation_date, '%m/%d/%Y'), '') as AF_recurring_latest_donation_date,
    IFNULL(DATE_FORMAT(foundation_recurring_month_latest_donation_date, '%m/%d/%Y'), '') as AF_recurring_month_latest_donation_date,
    IFNULL(DATE_FORMAT(foundation_recurring_year_latest_donation_date, '%m/%d/%Y'), '') as AF_recurring_year_latest_donation_date,
    IFNULL(DATE_FORMAT(foundation_recurring_latest_cancel_date, '%m/%d/%Y'), '') as AF_recurring_latest_cancel_date,
    COALESCE(latest.recurring_latest_native_amount, 0) as AF_recurring_latest_native_amount,
    COALESCE(latest.recurring_latest_currency, '') as AF_recurring_latest_currency,
    COALESCE(latest.recurring_latest_currency_symbol, '') as AF_recurring_latest_currency_symbol,
    COALESCE(latest.recurring_latest_donation_source, '') as AF_recurring_latest_donation_source,
    IF (pp.name IN ('adyen', 'ingenico') AND foundation_recurring_active_count = 1 AND recurring_has_upgrade_activity = 0 AND cr.frequency_unit = 'month', 'Yes', 'No')
        as AF_recurring_eligible_for_upgrade,
    '' as both_funds_has_given_on_email,
    e.modified_date,
    COALESCE(latest_donation_source, '') as both_funds_latest_donation_source,
    '' as both_funds_latest_payment_method,
    all_funds_total_2019_2020 as both_funds_usd_total_fy1920,
    all_funds_total_2020_2021 as both_funds_usd_total_fy2021,
    all_funds_total_2021_2022 as both_funds_usd_total_fy2122,
    all_funds_total_2022_2023 as both_funds_usd_total_fy2223,
    all_funds_total_2023_2024 as both_funds_usd_total_fy2324,
    all_funds_total_2024_2025 as both_funds_usd_total_fy2425,
    all_funds_total_2025_2026 as both_funds_usd_total_fy2526,
    all_funds_total_2026_2027 as both_funds_usd_total_fy2627,
    IFNULL(gift.matching_gifts_provider_info_url, '') as matching_gifts_provider_info_url,
    IFNULL(gift.guide_url, '') matching_gifts_guide_url,
    IFNULL(gift.online_form_url, '') matching_gifts_online_form_url,
    IFNULL(most_recent_cancel_reason, '') most_recent_cancel_reason,
    IF(is_eligible_for_donor_portal = 1, 'Yes', 'No') AS is_eligible_for_donor_portal
  FROM (
    SELECT *,
    CASE
      WHEN donor_status_bin & 2048 /* B'100000000000' */ THEN 2
      WHEN donor_status_bin & 1024 /* B'010000000000' */ THEN 4
      WHEN donor_status_bin &  512 /* B'001000000000' */ THEN 6
      WHEN donor_status_bin &  256 /* B'000100000000' */ THEN 8
      WHEN donor_status_bin &  128 /* B'000010000000' */ THEN 12
      WHEN donor_status_bin &   64 /* B'000001000000' */ THEN 14
      WHEN donor_status_bin &   32 /* B'000000100000' */ THEN 16
      -- Has a donation this year and one last year (and potentially others)
      WHEN donor_status_bin & 24 = 24 /* B'000000011000' */ THEN 20
      -- Note exact match, just one donation this year and nothing else
      WHEN donor_status_bin =   16 /* B'000000010000' */ THEN 25
      -- Has a donation this year (and something else, since above not matched)
      WHEN donor_status_bin &   16 /* B'000000010000' */ THEN 30
      -- Has a donation last year (and maybe before). Not this year, since above not matched)
      WHEN donor_status_bin &    8 /* B'000000001000' */ THEN 35
      -- Last donation two years ago
      WHEN donor_status_bin &    4 /* B'000000000100' */ THEN 50
      -- Last donation up to 5 years ago
      WHEN donor_status_bin &    2 /* B'000000000010' */ THEN 60
      WHEN donor_status_bin &    1 /* B'000000000001' */ THEN 70
      ELSE 1000
    END as donor_status_id,
    CASE
      WHEN donor_status_overall_bin & 24 = 24 THEN 10 -- this and last -> consecutive this year
      WHEN donor_status_overall_bin      = 16 THEN 30 -- only this year -> new this year
      WHEN donor_status_overall_bin & 16 = 16 THEN 20 -- this and any other -> reactivated this year
      WHEN donor_status_overall_bin & 12 = 12 THEN 40 -- last year and the year before -> consecutive last year
      WHEN donor_status_overall_bin      =  8 THEN 60 -- only last year -> new last year
      WHEN donor_status_overall_bin &  8 =  8 THEN 50 -- last year and any other -> reactivated last year
      WHEN donor_status_overall_bin &  4 =  4 THEN 70 -- lapsed
      WHEN donor_status_overall_bin &  2 =  2 THEN 80 -- deep lapsed
      WHEN donor_status_overall_bin &  1 =  1 THEN 90 -- ultra lapsed
      ELSE 99
    END as donor_status_overall,
    CASE
      WHEN donor_status_otg_bin & 24 = 24 THEN 10 -- this and last -> consecutive this year
      WHEN donor_status_otg_bin      = 16 THEN 30 -- only this year -> new this year
      WHEN donor_status_otg_bin & 16 = 16 THEN 20 -- this and any other -> reactivated this year
      WHEN donor_status_otg_bin & 12 = 12 THEN 40 -- last year and the year before -> consecutive last year
      WHEN donor_status_otg_bin      =  8 THEN 60 -- only last year -> new last year
      WHEN donor_status_otg_bin &  8 =  8 THEN 50 -- last year and any other -> reactivated last year
      WHEN donor_status_otg_bin &  4 =  4 THEN 70 -- lapsed
      WHEN donor_status_otg_bin &  2 =  2 THEN 80 -- deep lapsed
      WHEN donor_status_otg_bin &  1 =  1 THEN 90 -- ultra lapsed
      ELSE 99
    END as donor_status_otg,
    CASE
      WHEN donor_status_recur_overall_bin      = 32 THEN 25 -- new only -> new
      WHEN donor_status_recur_overall_bin & 32 = 32 THEN 15 -- new & anything else -> active (could be new, but most likely active)
      WHEN donor_status_recur_overall_bin & 16 = 16 THEN 15 -- any active
      WHEN donor_status_recur_overall_bin &  8 =  8 THEN 35 -- paused
      WHEN donor_status_recur_overall_bin &  4 =  4 THEN 45 -- failing
      WHEN donor_status_recur_overall_bin &  2 =  2 THEN 55 -- failed
      WHEN donor_status_recur_overall_bin &  1 =  1 THEN 65 -- cancelled
      ELSE 95
    END as donor_status_recur_overall,
    CASE
      WHEN donor_status_recur_month_bin      = 32 THEN 25 -- new only -> new
      WHEN donor_status_recur_month_bin & 32 = 32 THEN 15 -- new & anything else -> active (could be new, but most likely active)
      WHEN donor_status_recur_month_bin & 16 = 16 THEN 15 -- any active
      WHEN donor_status_recur_month_bin &  8 =  8 THEN 35 -- paused
      WHEN donor_status_recur_month_bin &  4 =  4 THEN 45 -- failing
      WHEN donor_status_recur_month_bin &  2 =  2 THEN 55 -- failed
      WHEN donor_status_recur_month_bin &  1 =  1 THEN 65 -- cancelled
      ELSE 95
    END as donor_status_recur_month,
    CASE
      WHEN donor_status_recur_year_bin      = 32 THEN 25 -- new only -> new
      WHEN donor_status_recur_year_bin & 32 = 32 THEN 15 -- new & anything else -> active (could be new, but most likely active)
      WHEN donor_status_recur_year_bin & 16 = 16 THEN 15 -- any active
      WHEN donor_status_recur_year_bin &  8 =  8 THEN 35 -- paused
      WHEN donor_status_recur_year_bin &  4 =  4 THEN 45 -- failing
      WHEN donor_status_recur_year_bin &  2 =  2 THEN 55 -- failed
      WHEN donor_status_recur_year_bin &  1 =  1 THEN 65 -- cancelled
      ELSE 95
    END as donor_status_recur_year
  FROM silverpop_export) AS e
  LEFT JOIN civicrm.civicrm_value_1_prospect_5 v ON v.entity_id = contact_id
  LEFT JOIN silverpop_prospect prospect ON prospect.email = e.email
  LEFT JOIN silverpop_legacy_society legacy_society ON legacy_society.email = e.email
  LEFT JOIN civicrm.civicrm_contact c ON c.id = contact_id
  LEFT JOIN silverpop_latest_direct_mail dm ON dm.email = e.email
  LEFT JOIN silverpop_export_leadgen lg ON lg.email = e.email
  LEFT JOIN silverpop_export_sms_optin sms_optin ON sms_optin.email = e.email
  LEFT JOIN silverpop_export_latest latest ON e.email = latest.email
  LEFT JOIN silverpop_mg_gift_date mggd ON mggd.email = e.email
  LEFT JOIN preference_tags pt ON pt.email = e.email
  LEFT JOIN civicrm.civicrm_value_matching_gift gift ON gift.entity_id = e.employer_id
  LEFT JOIN civicrm.civicrm_contribution_recur cr ON e.foundation_recurring_latest_contribution_recur_id = cr.id
  LEFT JOIN cancel_reason ON cancel_reason.email = e.email
  LEFT JOIN civicrm.civicrm_payment_processor pp ON cr.payment_processor_id = pp.id;

SET @sql =CONCAT("CREATE OR REPLACE VIEW silverpop_export_view AS
SELECT ContactID,
IsoLang,

AF_donation_count,
AF_first_donation_date,
AF_has_active_recurring_donation,
AF_recurring_first_donation_date,
AF_recurring_latest_donation_date,
AF_recurring_month_latest_donation_date,
AF_recurring_year_latest_donation_date,
AF_recurring_latest_cancel_date,
AF_recurring_latest_native_amount,
AF_recurring_latest_currency,
AF_recurring_latest_currency_symbol,
AF_recurring_latest_donation_source,
AF_recurring_eligible_for_upgrade,
both_funds_lifetime_usd_total,
both_funds_donation_count,
both_funds_first_donation_date,
first_donation_usd,
first_donation_was_recur,
last_recurring_amount_change,
last_recurring_amount_change_date,
last_otg_amount_change,
last_otg_amount_change_date,
both_funds_has_given_on_email,
both_funds_highest_native_amount,
both_funds_highest_native_currency,
both_funds_highest_donation_date,
both_funds_highest_usd_amount,
both_funds_latest_currency,
both_funds_latest_currency_symbol,
both_funds_latest_donation_date,
both_funds_overall_latest_donation_date,
both_funds_latest_donation_is_endowment,
both_funds_latest_donation_source,
both_funds_latest_native_amount,
both_funds_latest_payment_method,
both_funds_overall_latest_currency,
both_funds_overall_latest_currency_symbol,
both_funds_overall_latest_native_amount,
both_funds_overall_latest_donation_source,
both_funds_overall_latest_cy_native_total,
both_funds_overall_latest_cy_count,
both_funds_usd_total_fy1920,
both_funds_usd_total_fy2021,
both_funds_usd_total_fy2122,
both_funds_usd_total_fy2223,
both_funds_usd_total_fy2324,
both_funds_usd_total_fy2425,
both_funds_usd_total_fy2526,
both_funds_usd_total_fy2627,
contact_hash,
country,
dataaxle_is_grandparent,
direct_mail_latest_appeal,
donor_segment_overall,
previous_segment,
previous_segment_change_date,
daf_contact_id,
years_consecutive,
donor_segment_id,
donor_status_id,
donor_status_otg,
donor_status_overall,
donor_status_recur_overall,
donor_status_recur_month,
donor_status_recur_year,
email,
email_greeting,
double_opt_in_activity,
employer_id,
employer_name,
matching_gifts_provider_info_url,
matching_gifts_guide_url,
matching_gifts_online_form_url,
endowment_donation_count,
endowment_first_donation_date,
first_qcd_date,
last_qcd_date,
last_stock_date,
last_matched_gift_date,
firstname,
gender,
exceptional_upgrade_prospect,
is_eligible_for_donor_portal,
lastname,
latest_optin_response,
leadgen_submit_date,
leadgen_source,
sms_donateform_optin_date,
most_recent_cancel_reason,
pg_stage,
postal_code,
preferences_tags,
relationship_manager,
state,
TS_birth_date,
TS_charitable_contributions_decile,
TS_disc_income_decile,
TS_estimated_net_worth,
TS_family_composition,
TS_income_range,
TS_occupation,
wikipedia_legacy_society
FROM silverpop_export_view_full
WHERE ((opted_out = 0
  AND (opted_in IS NULL OR opted_in = 1)
  ) OR sms_consent = 1)
AND modified_date BETWEEN '", @startDate, "' AND '", @endDate, "'");
prepare stmnt1 from @sql;
execute stmnt1;
deallocate prepare stmnt1;
