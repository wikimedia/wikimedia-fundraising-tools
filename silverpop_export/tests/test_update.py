# -*- coding: utf-8 -*-
import datetime
from decimal import Decimal
from unittest import mock
import pymysql
import os
import warnings

import database.db
import silverpop_export.update

import pytest


@pytest.fixture()
def testdb():
    # FIXME: parameterize test configuration better
    db_pass = None
    if 'CI' in os.environ:
        # We're running under CI.  Assume things.
        db_name = "test"
        db_user = "root"
        db_host = "127.0.0.1"
    else:
        db_name = "test"
        db_user = "test"
        db_host = "database"

    db_params = {"user": db_user, "host": db_host, "charset": "utf8mb4"}
    if db_pass:
        db_params['passwd'] = db_pass

    conn = database.db.Connection(**db_params)
    conn.execute("set default_storage_engine=memory")
    conn.execute("drop database if exists " + db_name)
    conn.execute("create database " + db_name)
    conn.db_conn.select_db(db_name)

    return [conn, db_name]


def test_test_setup(testdb):
    '''
    Set up the civcrm and export databases and run the update with no data.
    '''
    conn, db_name = testdb
    print("Conn:", conn, "dbname:", db_name)

    run_update_with_fixtures(testdb, fixture_queries=[])


def test_duplicate(testdb):
    '''
    Test that we export one record for a duplicate contact.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0),
        (2, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (2, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select count(*) from silverpop_export")
    assert cursor.fetchone() == (1,)


def test_duplicate_email_selection(testdb):
    '''
    Test how the master contact is chosen for an email shared between contacts, with one
    email per step where only that step picks the right contact:
      1. Individuals over Organizations
      2. the latest OTG donation
      3. the latest donation of any kind
      4. the lowest contact id
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (id, contact_id, email, is_primary, on_hold) values
        (1, 2, 'individual@localhost', 1, 0),
        (2, 1, 'individual@localhost', 1, 0),
        (3, 5, 'otg@localhost', 1, 0),
        (4, 3, 'otg@localhost', 1, 0),
        (5, 4, 'otg@localhost', 1, 0),
        (6, 7, 'anydonation@localhost', 1, 0),
        (7, 6, 'anydonation@localhost', 1, 0),
        (8, 8, 'lowestid@localhost', 1, 0),
        (9, 9, 'lowestid@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    update civicrm_contact set contact_type = 'Organization' where id = 1;
    """, """
    insert into wmf_donor (entity_id, last_otg_donation_date, all_funds_last_donation_date) values
        -- the Organization has the latest donation, but the Individual wins
        (1, '2025-01-01', '2025-01-01'),
        (2, '2023-01-01', '2023-01-01'),
        -- contact 5 has the latest OTG donation, over 3 and 4 with later recurring donations
        (3, '2023-01-01', '2024-06-01'),
        (4, NULL, '2025-06-01'),
        (5, '2024-01-01', '2024-01-01'),
        -- no OTG donations, contact 7 has the latest recurring donation
        (6, NULL, '2024-01-01'),
        (7, NULL, '2025-01-01');
        -- no donations for 8 & 9, the lowest contact id wins
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select email, contact_id from silverpop_export order by id")
    assert cursor.fetchall() == (
        ('individual@localhost', 2),
        ('otg@localhost', 5),
        ('anydonation@localhost', 7),
        ('lowestid@localhost', 8),
    )


def test_duplicate_opted_in_any_no_wins(testdb):
    '''
    Test that opted_in for a shared email is 0 if any contact sharing it said no,
    else 1 if any said yes, and stays NULL if no contact has responded.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (id, contact_id, email, is_primary, on_hold) values
        (1, 1, 'anyno@localhost', 1, 0),
        (2, 2, 'anyno@localhost', 1, 0),
        (3, 3, 'anyno@localhost', 1, 0),
        (4, 4, 'yes@localhost', 1, 0),
        (5, 5, 'yes@localhost', 1, 0),
        (6, 6, 'noresponse@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    -- the master is the lowest contact id, the responses that should win are on other contacts
    insert into civicrm_value_1_communication_4 (id, entity_id, opt_in) values
        (1, 1, NULL),
        (2, 2, 1),
        (3, 3, 0),
        (4, 4, NULL),
        (5, 5, 1),
        (6, 6, NULL);
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select email, opted_in from silverpop_export order by id")
    assert cursor.fetchall() == (
        ('anyno@localhost', 0),
        ('yes@localhost', 1),
        ('noresponse@localhost', None),
    )


def test_tag(testdb):
    '''
    Test that we export preference tags.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0),
        (2, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (2, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_entity_tag (id, tag_id, entity_id) values
        (1, 1, 1),
        (2, 2, 1),
        (3, 2, 2);
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select preferences_tags from silverpop_export_view WHERE email = 'person1@localhost'")
    assert cursor.fetchone() == ('exclude-from-6C-annual-campaigns;exclude-from-direct-mail-campaigns',)


def test_no_donations(testdb):
    '''
    Test that we set the donation-related fields correctly when a contact has
    no donations.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("""
        select AF_has_active_recurring_donation,
            AF_recurring_latest_donation_date,
            AF_recurring_first_donation_date, both_funds_highest_usd_amount,
            both_funds_highest_native_amount, both_funds_highest_native_currency,
            both_funds_highest_donation_date, both_funds_lifetime_usd_total,
            AF_donation_count, both_funds_latest_currency, both_funds_latest_native_amount,
            both_funds_latest_donation_date, years_consecutive
        from silverpop_export_view
    """)
    actual = cursor.fetchone()
    expected = ('No', '', '', Decimal('0.00'),
                Decimal('0.00'), '',
                '', Decimal('0.00'),
                0, '', Decimal('0.00'),
                '', 0)
    assert actual == expected


def test_refund_history(testdb):
    '''
    Test that we don't include refunded donations in a donor's history
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, '2015-01-03', 15.25, 'xyz123', 1, 1),
        (2, 1, '2016-05-05', 25.25, 'abc456', 9, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 20.15, 'CAD'),
        (2, 35.15, 'CAD');
     """, """
        insert into wmf_donor (entity_id, lifetime_including_endowment, last_donation_amount, last_donation_usd, last_donation_currency, first_donation_date, all_funds_last_donation_date, last_otg_donation_date, number_donations) values
            (1, 15.25, 20.15, 15.25, 'CAD', '2015-01-03', '2015-01-03', '2015-01-03', 1);
     """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select highest_usd_amount, all_funds_lifetime_usd_total, donation_count, latest_currency, latest_native_amount, all_funds_latest_otg_donation_date from silverpop_export")
    expected = (Decimal('15.25'), Decimal('15.25'), 1, 'CAD', Decimal('20.15'), datetime.datetime(2015, 1, 3))
    assert cursor.fetchone() == expected


def test_first_donation(testdb):
    """
    Test that we correctly calculate the first donation date,
    not counting refunded donations.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, '2015-01-03', 15.25, 'xyz123', 9, 1),
        (2, 1, '2016-05-05', 25.25, 'abc456', 1, 1),
        (3, 1, '2017-05-05', 35.35, 'def789', 1, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 20.15, 'CAD'),
        (2, 35.15, 'CAD'),
        (3, 45.25, 'CAD');
    """, """
       insert into wmf_donor (entity_id, lifetime_including_endowment, last_donation_amount, last_donation_usd, last_donation_currency, first_donation_date, all_funds_last_donation_date) values
       (1, 60.70, 45.25, 35.35, 'CAD', '2016-05-05', '2017-05-05');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select foundation_first_donation_date from silverpop_export")
    expected = (datetime.datetime(2016, 5, 5),)
    assert cursor.fetchone() == expected


def test_first_donation_was_recur_and_usd(testdb):
    """
    first_donation_was_recur and first_donation_usd should both come from the
    donor row with the earliest all_funds_first_donation_date across all
    contacts sharing an email.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'merged@localhost', 1, 0),
        (2, 'merged@localhost', 1, 0),
        (3, 'merged@localhost', 1, 0),
        (4, 'nonrecur@localhost', 1, 0),
        (5, 'nonrecur@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into wmf_donor (entity_id, all_funds_first_donation_date, first_donation_was_recur, first_donation_usd) values
        (1, '2016-05-05', 0, 5.00),
        (2, '2015-01-03', 1, 1234.50),
        (3, '2019-05-05', 0, 10.00),
        (4, '2015-01-03', 0, 7.25),
        (5, '2016-05-05', 1, 999.99);
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select first_donation_was_recur, first_donation_usd from silverpop_export_view where email = 'merged@localhost'")
    assert cursor.fetchone() == ("Yes", Decimal("1234.50"))
    cursor.execute("select first_donation_was_recur, first_donation_usd from silverpop_export_view where email = 'nonrecur@localhost'")
    assert cursor.fetchone() == ("No", Decimal("7.25"))


def test_last_recurring_amount_change(testdb):
    """
    last_recurring_amount_change should come from the donor row with the most
    recent last_recurring_amount_change_date across all contacts sharing an
    email. The amount and its date are always both NULL or both populated.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'merged@localhost', 1, 0),
        (2, 'merged@localhost', 1, 0),
        (3, 'nochange@localhost', 1, 0),
        (4, 'mixed@localhost', 1, 0),
        (5, 'mixed@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into wmf_donor (entity_id, last_recurring_amount_change, last_recurring_amount_change_date) values
        (1, 10.00, '2023-01-15'),
        (2, 25.00, '2024-06-01'),
        (3, NULL, NULL),
        (4, 30.00, '2022-03-20'),
        (5, NULL, NULL);
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute(
        "select last_recurring_amount_change, last_recurring_amount_change_date "
        "from silverpop_export_stat where email = 'merged@localhost'"
    )
    assert cursor.fetchone() == (Decimal("25.00"), datetime.datetime(2024, 6, 1, 0, 0))

    cursor.execute(
        "select last_recurring_amount_change, last_recurring_amount_change_date "
        "from silverpop_export_view where email = 'nochange@localhost'"
    )
    assert cursor.fetchone() == ("", "")

    cursor.execute(
        "select last_recurring_amount_change, last_recurring_amount_change_date "
        "from silverpop_export_stat where email = 'mixed@localhost'"
    )
    assert cursor.fetchone() == (Decimal("30.00"), datetime.datetime(2022, 3, 20, 0, 0))


def test_last_otg_amount_change(testdb):
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'run@localhost', 1, 0),
        (2, 'negative@localhost', 1, 0),
        (3, 'currencyskip@localhost', 1, 0),
        (4, 'nochange@localhost', 1, 0),
        (5, 'recurignored@localhost', 1, 0),
        (6, 'merged@localhost', 1, 0),
        (7, 'merged@localhost', 1, 0),
        (8, 'mergechange@localhost', 1, 0),
        (9, 'mergechange@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_contribution (id, contact_id, contribution_recur_id, receive_date, total_amount, contribution_status_id) values
        -- run: amount changed on the middle gift, latest just repeats it
        (101, 1, NULL, '2022-01-01', 8.00, 1),
        (102, 1, NULL, '2023-03-15', 12.00, 1),
        (103, 1, NULL, '2024-05-01', 12.00, 1),
        -- negative: downgraded amount
        (201, 2, NULL, '2023-01-01', 20.00, 1),
        (202, 2, NULL, '2024-01-01', 16.00, 1),
        -- currencyskip: intervening USD gift is ignored entirely
        (301, 3, NULL, '2022-01-01', 12.00, 1),
        (302, 3, NULL, '2023-01-01', 99.00, 1),
        (303, 3, NULL, '2024-01-01', 16.00, 1),
        -- nochange: same amount both times
        (401, 4, NULL, '2023-01-01', 16.00, 1),
        (402, 4, NULL, '2024-01-01', 16.00, 1),
        -- recurignored: recurring gift between the one-time gifts doesn't count
        (501, 5, NULL, '2022-06-01', 12.00, 1),
        (502, 5, 1, '2023-06-01', 80.00, 1),
        (503, 5, NULL, '2024-01-01', 16.00, 1),
        -- merged: contact 6 has a change but contact 7 (no change) gave more recently
        (601, 6, NULL, '2023-01-01', 8.00, 1),
        (602, 6, NULL, '2023-06-01', 16.00, 1),
        (701, 7, NULL, '2024-06-01', 30.00, 1),
        -- mergechange: contact 9 has the change and the latest gift
        (801, 8, NULL, '2022-01-01', 8.00, 1),
        (901, 9, NULL, '2023-01-01', 12.00, 1),
        (902, 9, NULL, '2024-02-01', 20.00, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (101, 10.00, 'CAD'),
        (102, 15.00, 'CAD'),
        (103, 15.00, 'CAD'),
        (201, 25.00, 'CAD'),
        (202, 20.00, 'CAD'),
        (301, 15.00, 'CAD'),
        (302, 99.00, 'USD'),
        (303, 20.00, 'CAD'),
        (401, 20.00, 'CAD'),
        (402, 20.00, 'CAD'),
        (501, 15.00, 'CAD'),
        (502, 100.00, 'CAD'),
        (503, 20.00, 'CAD'),
        (601, 10.00, 'CAD'),
        (602, 20.00, 'CAD'),
        (701, 30.00, 'CAD'),
        (801, 10.00, 'CAD'),
        (901, 15.00, 'CAD'),
        (902, 25.00, 'CAD');
    """, """
    insert into wmf_donor (entity_id, last_otg_donation_date, last_donation_amount, last_donation_currency) values
        (1, '2024-05-01', 15.00, 'CAD'),
        (2, '2024-01-01', 20.00, 'CAD'),
        (3, '2024-01-01', 20.00, 'CAD'),
        (4, '2024-01-01', 20.00, 'CAD'),
        (5, '2024-01-01', 20.00, 'CAD'),
        (6, '2023-06-01', 20.00, 'CAD'),
        (7, '2024-06-01', 30.00, 'CAD'),
        (8, '2022-01-01', 10.00, 'CAD'),
        (9, '2024-02-01', 25.00, 'CAD');
    """])

    expected = sorted([
        ('currencyskip@localhost', '5.00', '01/01/2024'),
        ('mergechange@localhost', '10.00', '02/01/2024'),
        ('merged@localhost', '', ''),
        ('negative@localhost', '-5.00', '01/01/2024'),
        ('nochange@localhost', '', ''),
        ('recurignored@localhost', '5.00', '01/01/2024'),
        ('run@localhost', '5.00', '03/15/2023'),
    ])

    cursor = conn.db_conn.cursor()
    cursor.execute(
        "select email, last_otg_amount_change, last_otg_amount_change_date "
        "from silverpop_export_view where email like '%@localhost' order by email"
    )
    assert sorted(cursor.fetchall()) == expected


def test_previous_segment(testdb):
    """
    For merged emails the values come from the contact with the
    lowest id / highest giving current segment.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'merged@localhost', 1, 0),
        (2, 'merged@localhost', 1, 0),
        (3, 'nohistory@localhost', 1, 0),
        (4, 'statusonly@localhost', 1, 0),
        (5, 'backfill@localhost', 1, 0),
        (6, 'multichange@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into wmf_donor (entity_id, donor_segment_overall) values
        (1, 200),
        (2, 700),
        (3, 400),
        (4, 500),
        (5, 600),
        (6, 100);
    """, """
    insert into wmf_donor_history (entity_id, donor_segment_overall, changed_fields, log_date, log_id) values
        -- contact 1 moved 300 -> 200, contact 2 moved 800 -> 700. Contact 1 has
        -- the lower current segment so its history is used for the merged email.
        (1, 300, CONCAT(CHAR(1), '1', CHAR(1)), '2023-01-15', 1),
        (1, 200, CONCAT(CHAR(1), '1', CHAR(1)), '2024-03-01', 2),
        (2, 800, CONCAT(CHAR(1), '1', CHAR(1)), '2023-05-01', 3),
        (2, 700, CONCAT(CHAR(1), '1', CHAR(1)), '2024-06-01', 4),
        -- contact 3 only has its insert row so has no previous segment.
        (3, 400, CONCAT(CHAR(1), '1', CHAR(1)), '2023-01-15', 5),
        -- contact 4's only change since its insert row (which changed segment &
        -- status, field 2) is a status-only change, so no previous segment.
        (4, 500, CONCAT(CHAR(1), '1', CHAR(1), '2', CHAR(1)), '2023-01-15', 6),
        (4, 500, CONCAT(CHAR(1), '2', CHAR(1)), '2024-01-15', 7),
        -- contact 5's insert row was backfilled with a later log_id but an
        -- earlier log_date - log_date ordering should prevail.
        (5, 600, CONCAT(CHAR(1), '1', CHAR(1)), '2024-01-15', 10),
        (5, 900, CONCAT(CHAR(1), '1', CHAR(1)), '2023-01-15', 11),
        -- contact 6 moved 300 -> 200 -> 100: previous is the middle value
        (6, 300, CONCAT(CHAR(1), '1', CHAR(1)), '2023-01-15', 12),
        (6, 200, CONCAT(CHAR(1), '1', CHAR(1)), '2023-06-15', 13),
        (6, 100, CONCAT(CHAR(1), '1', CHAR(1)), '2024-02-15', 14);
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute(
        "select previous_segment, previous_segment_change_date "
        "from silverpop_export_view where email = 'merged@localhost'"
    )
    assert cursor.fetchone() == ('300', '03/01/2024')

    cursor.execute(
        "select previous_segment, previous_segment_change_date "
        "from silverpop_export_view where email = 'nohistory@localhost'"
    )
    assert cursor.fetchone() == ('', '')

    cursor.execute(
        "select previous_segment, previous_segment_change_date "
        "from silverpop_export_view where email = 'statusonly@localhost'"
    )
    assert cursor.fetchone() == ('', '')

    cursor.execute(
        "select previous_segment, previous_segment_change_date "
        "from silverpop_export_view where email = 'backfill@localhost'"
    )
    assert cursor.fetchone() == ('900', '01/15/2024')

    cursor.execute(
        "select previous_segment, previous_segment_change_date "
        "from silverpop_export_view where email = 'multichange@localhost'"
    )
    assert cursor.fetchone() == ('200', '02/15/2024')


def test_daf_contact_id(testdb):
    """
    daf_contact_id is the contact id of the contact's DAF, taking the lowest id
    across merged contacts and multiple DAF relationships.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'merged@localhost', 1, 0),
        (2, 'merged@localhost', 1, 0),
        (3, 'multidaf@localhost', 1, 0),
        (4, 'inactivedaf@localhost', 1, 0),
        (5, 'nodaf@localhost', 1, 0),
        (6, 'gift@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_relationship_cache (near_contact_id, far_contact_id, far_relation, is_active) values
        (1, 105, 'Holds a Donor Advised Fund of', 1),
        (2, 103, 'Holds a Donor Advised Fund of', 1),
        -- contact 3 has two DAF relationships plus an unrelated relationship.
        (3, 104, 'Holds a Donor Advised Fund of', 1),
        (3, 102, 'Holds a Donor Advised Fund of', 1),
        (3, 101, 'Employer of', 1),
        -- contact 4's only DAF relationship is inactive.
        (4, 106, 'Holds a Donor Advised Fund of', 0);
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, contribution_status_id) values
        -- contact 6 has no DAF relationship but has given a Donor Advised Fund gift.
        (601, 6, '2024-01-01', 100, 1);
    """, """
    insert into civicrm_value_1_gift_data_7 (id, entity_id, campaign) values
        (101, 601, 'Donor Advised Fund');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute(
        "select daf_contact_id from silverpop_export_view where email = 'merged@localhost'"
    )
    assert cursor.fetchone() == ('103',)

    cursor.execute(
        "select daf_contact_id from silverpop_export_view where email = 'multidaf@localhost'"
    )
    assert cursor.fetchone() == ('102',)

    cursor.execute(
        "select daf_contact_id from silverpop_export_view where email = 'inactivedaf@localhost'"
    )
    assert cursor.fetchone() == ('',)

    cursor.execute(
        "select daf_contact_id from silverpop_export_view where email = 'nodaf@localhost'"
    )
    assert cursor.fetchone() == ('',)

    cursor.execute(
        "select daf_contact_id from silverpop_export_view where email = 'gift@localhost'"
    )
    assert cursor.fetchone() == ('6',)


def test_mg_dates(testdb):
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (id, contact_id, email, is_primary, on_hold) values
        (1, 1, 'qcd@localhost', 1, 0),
        (2, 2, 'qcd@localhost', 1, 0),
        (3, 3, 'stock@localhost', 1, 0),
        (4, 4, 'both@localhost', 1, 0),
        (5, 5, 'neither@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, contribution_status_id, payment_instrument_id) values
        -- QCD gifts for the merged contacts 1 & 2: earliest & latest span both contacts.
        (101, 1, '2022-03-15', 100, 1, NULL),
        (102, 2, '2024-06-20', 100, 1, NULL),
        (103, 1, '2020-01-10', 100, 1, NULL),
        -- Pending QCD gift: excluded despite being the earliest.
        (104, 1, '2019-01-01', 100, 2, NULL),
        -- Completed gift for contact 1 but not a Retirement Fund campaign: excluded.
        (105, 1, '2025-12-31', 100, 1, NULL),
        -- Zero-amount QCD gift: excluded despite being the latest.
        (106, 1, '2026-01-01', 0, 1, NULL),
        -- Stock donations for contact 3.
        (201, 3, '2021-05-05', 100, 1, 188),
        (202, 3, '2023-08-08', 100, 1, 188),
        -- Pending stock donation: excluded despite being the latest.
        (203, 3, '2025-01-01', 100, 3, 188),
        -- Stock refund (negative amount): excluded despite being the latest.
        (204, 3, '2025-02-02', -100, 1, 188),
        -- Contact 4 has a QCD gift, a stock donation and (below) a matched gift.
        (301, 4, '2023-02-02', 100, 1, NULL),
        (302, 4, '2024-04-04', 100, 1, 188),
        -- Contributions for soft credits
        (401, 90, '2021-07-07', 100, 1, NULL),
        (402, 90, '2023-09-09', 100, 1, NULL),
        -- Pending matched gift: excluded despite being the latest.
        (403, 90, '2025-05-05', 100, 2, NULL),
        -- Zero-amount matched gift: excluded despite being the latest.
        (404, 90, '2025-06-06', 0, 1, NULL),
        -- Matching gift for contact 4.
        (405, 90, '2022-08-08', 100, 1, NULL),
        -- Completed contribution crediting contact 5, but not a matched_gift soft credit.
        (406, 90, '2024-01-01', 100, 1, NULL);
    """, """
    insert into civicrm_value_1_gift_data_7 (id, entity_id, campaign) values
        (1, 101, 'Retirement Fund'),
        (2, 102, 'Retirement Fund'),
        (3, 103, 'Retirement Fund'),
        (4, 104, 'Retirement Fund'),
        (5, 105, 'Something Else'),
        (6, 301, 'Retirement Fund'),
        (7, 106, 'Retirement Fund');
    """, """
    insert into civicrm_contribution_soft (id, contribution_id, contact_id, soft_credit_type_id) values
        (1, 401, 1, 9),
        (2, 402, 2, 9),
        (3, 403, 1, 9),
        (4, 404, 1, 9),
        (5, 405, 4, 9),
        -- A non-matched-gift soft credit.
        (6, 406, 5, 10);
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select first_qcd_date, last_qcd_date, last_stock_date, last_matched_gift_date from silverpop_export_view where email = 'qcd@localhost'")
    assert cursor.fetchone() == ('01/10/2020', '06/20/2024', '', '09/09/2023')

    cursor.execute("select first_qcd_date, last_qcd_date, last_stock_date, last_matched_gift_date from silverpop_export_view where email = 'stock@localhost'")
    assert cursor.fetchone() == ('', '', '08/08/2023', '')

    cursor.execute("select first_qcd_date, last_qcd_date, last_stock_date, last_matched_gift_date from silverpop_export_view where email = 'both@localhost'")
    assert cursor.fetchone() == ('02/02/2023', '02/02/2023', '04/04/2024', '08/08/2022')

    cursor.execute("select first_qcd_date, last_qcd_date, last_stock_date, last_matched_gift_date from silverpop_export_view where email = 'neither@localhost'")
    assert cursor.fetchone() == ('', '', '', '')


def test_pg_stage_and_relationship_manager(testdb):
    """
    pg_stage & relationship_manager are exported as the labels of the option
    values stored on the prospect record, empty when unset or no prospect row.
    Exceptional Upgrade Prospect is exported as a Yes/No flag, defaulting to No when there is no prospect row.

    Contacts 1 and 2 share an email, which the export collapses to a single row
    keyed by whichever contact wins deduplication (here the higher email id, so
    the non-prospect contact 2). The prospect flags on the losing contact (1)
    must still surface for that shared email.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (id, contact_id, email, is_primary, on_hold) values
        (1, 1, 'prospect@localhost', 1, 0),
        (2, 2, 'prospect@localhost', 1, 0),
        (3, 3, 'stageonly@localhost', 1, 0),
        (4, 4, 'noprospect@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_value_1_prospect_5 (id, entity_id, pg_stage_177, relationship_manager_284, exceptional_upgrade_prospect) values
        (1, 1, 'Qualification', 3, 1),
        (2, 3, 'Qualification', NULL, 0);
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute(
        "select pg_stage, relationship_manager, exceptional_upgrade_prospect from silverpop_export_view where email = 'prospect@localhost'"
    )
    assert cursor.fetchone() == ('Qualification', 'Jane Manager', 'Yes')

    cursor.execute(
        "select pg_stage, relationship_manager, exceptional_upgrade_prospect from silverpop_export_view where email = 'stageonly@localhost'"
    )
    assert cursor.fetchone() == ('Qualification', '', 'No')

    cursor.execute(
        "select pg_stage, relationship_manager, exceptional_upgrade_prospect from silverpop_export_view where email = 'noprospect@localhost'"
    )
    assert cursor.fetchone() == ('', '', 'No')


def test_wikipedia_legacy_society(testdb):
    """
    wikipedia_legacy_society is Yes only for contacts with a PG Commitment
    activity that is both confirmed and has a commitment date.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (id, contact_id, email, is_primary, on_hold) values
        (1, 1, 'member@localhost', 1, 0),
        (2, 2, 'member@localhost', 1, 0),
        (3, 3, 'unconfirmed@localhost', 1, 0),
        (4, 4, 'none@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_activity (id, activity_type_id) values
        (1, 146),
        (3, 146);
    """, """
    insert into civicrm_activity_contact (contact_id, activity_id, record_type_id) values
        (1, 1, 3),
        (3, 3, 3);
    """, """
    insert into civicrm_value_pg_commitment_25 (id, entity_id, commitment_confirmed__298, commitment_confirmation_date_299) values
        (1, 1, 1, '2026-01-01'),
        (3, 3, 0, '2026-01-01');
    """])

    cursor = conn.db_conn.cursor()

    cursor.execute("select wikipedia_legacy_society from silverpop_export_view where email = 'member@localhost'")
    assert cursor.fetchone() == ('Yes',)

    cursor.execute("select wikipedia_legacy_society from silverpop_export_view where email = 'unconfirmed@localhost'")
    assert cursor.fetchone() == ('No',)

    cursor.execute("select wikipedia_legacy_society from silverpop_export_view where email = 'none@localhost'")
    assert cursor.fetchone() == ('No',)


def test_highest_donation_date(testdb):
    """
    Test that we correctly calculate the highest donation date,
    using the most recent donation date if two donations of equal amounts to endowment and foundation are the highest.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0),
        (2, 'person2@localhost', 1, 0),
        (3, 'person3@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, '2015-01-03', 21.25, 'xyz123', 1, 1),
        (2, 1, '2016-05-05', 21.25, 'abc456', 1, 26),
        (3, 1, '2017-05-05', 11.25, 'def789', 1, 1),
        (4, 2, '2015-02-03', 32.25, 'abc123', 1, 1),
        (5, 2, '2018-05-05', 22.25, 'xyz456', 1, 26),
        (6, 3, '2017-05-05', 13.25, 'hij789', 1, 1),
        (7, 3, '2018-03-03', 33.25, 'def123', 1, 26);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 21.25, 'USD'),
        (2, 21.25, 'USD'),
        (3, 11.25, 'USD'),
        (4, 32.25, 'USD'),
        (5, 22.25, 'USD'),
        (6, 13.25, 'USD'),
        (7, 33.25, 'USD');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select both_funds_highest_donation_date from silverpop_export_view order by ContactID")
    assert cursor.fetchone() == ('05/05/2016',)
    assert cursor.fetchone() == ('02/03/2015',)
    assert cursor.fetchone() == ('03/03/2018',)


def test_native_amount(testdb):
    '''
    Test that we correctly calculate the highest native amount and currency
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, '2015-01-03', 9.50, 'xyz123', 1, 1),
        (2, 1, '2016-07-07', 10.95, 'nnn777', 1, 1),
        (3, 1, '2016-05-05', 10.00, 'abc456', 1, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 1000, 'JPY'),
        (2, 9.00, 'GBP'),
        (3, 10.00, 'USD');
        """, """
    insert into wmf_donor (entity_id, lifetime_including_endowment, last_donation_amount, last_donation_usd, last_donation_currency, first_donation_date) values
         (1, 30.45, 10.00, 10.00, 'USD', '2015-01-03');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select highest_usd_amount, highest_native_amount, highest_native_currency from silverpop_export")
    expected = (Decimal('10.95'), Decimal('9'), 'GBP')
    assert cursor.fetchone() == expected
    cursor.execute("select both_funds_highest_usd_amount, both_funds_highest_native_amount, both_funds_highest_native_currency from silverpop_export_view_full")
    actual = cursor.fetchone()
    assert actual == expected


def test_highest_amount_same_currency_tie_prefers_latest_date(testdb):
    '''
    When a donor's highest donation is tied between two contributions in the same
    currency, we use the most recent one - even though an older donation converted
    to a higher USD total_amount because the exchange rate was higher then.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, '2015-01-01', 140.00, 'xyz123', 1, 1),
        (2, 1, '2020-01-01', 120.00, 'abc456', 1, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 100.00, 'GBP'),
        (2, 100.00, 'GBP');
    """, """
    insert into wmf_donor (entity_id, lifetime_including_endowment, last_donation_amount, last_donation_usd, last_donation_currency, first_donation_date) values
         (1, 260.00, 100.00, 120.00, 'GBP', '2015-01-01');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select highest_usd_amount, highest_native_amount, highest_native_currency, highest_donation_date from silverpop_export")
    expected = (Decimal('120.00'), Decimal('100'), 'GBP', datetime.datetime(2020, 1, 1))
    assert cursor.fetchone() == expected


def test_highest_amount_across_currencies_uses_currencys_own_best(testdb):
    '''
    The highest donation is chosen by comparing each a contact's highest donation per
    currency and then picking the highest of those by USD total_amount.
    Pick the highest native amount, even if a lower amount has a higher USD conversion -
    that's the donor's actual highest, from their perspective.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, '2019-01-01', 80.00, 'xyz123', 1, 1),
        (2, 1, '2022-01-01', 81.00, 'abc456', 1, 1),
        (3, 1, '2021-01-01', 68.00, 'def789', 1, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 60.00, 'GBP'),
        (2, 59.00, 'GBP'),
        (3, 68.00, 'USD');
    """, """
    insert into wmf_donor (entity_id, lifetime_including_endowment, last_donation_amount, last_donation_usd, last_donation_currency, first_donation_date) values
         (1, 203.00, 68.00, 68.00, 'USD', '2019-01-01');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select highest_usd_amount, highest_native_amount, highest_native_currency, highest_donation_date from silverpop_export")
    expected = (Decimal('80.00'), Decimal('60'), 'GBP', datetime.datetime(2019, 1, 1))
    assert cursor.fetchone() == expected


def test_currency_symbol(testdb):
    '''
    Test that we correctly pull in the currency symbol for the latest donation
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, '2015-01-03', 9.50, 'xyz123', 1,1),
        (2, 1, '2017-07-07', 10.95, 'nnn777', 1, 1),
        (3, 1, '2016-05-05', 10.00, 'abc456', 1, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 1000, 'JPY'),
        (2, 9.00, 'GBP'),
        (3, 10.00, 'USD');
            """, """
    insert into wmf_donor (entity_id, lifetime_including_endowment, last_donation_amount, last_donation_usd, last_donation_currency, first_donation_date, all_funds_last_donation_date, last_otg_donation_date) values
        (1, 30.45, 10.00, 10.00, 'GBP', '2015-01-03', '2017-07-07', '2017-07-07');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select latest_currency, latest_currency_symbol from silverpop_export")
    expected = ('GBP', u'£')
    actual = cursor.fetchone()
    assert actual == expected


def test_latest_donation(testdb):
    '''
    Test that latest fields are correctly populated when the latest donation
    is endowment or foundation, and that both_funds_latest_donation_date is
    distinct from both_funds_overall_latest_donation_date (includes recurring).

    Also test that both_funds_overall_latest_currency/currency_symbol/
    native_amount/donation_source reflect that same overall (recurring
    included) latest donation, and that AF_recurring_latest_currency/
    native_amount/currency_symbol/donation_source reflect the contact's most
    recent recurring contribution.

    Also test that both_funds_overall_latest_cy_native_total & _cy_count
    include donations from both funds in the calendar year of the overall
    latest donation, with the total only including those in the latest
    currency donated in, and the count including all currencies. The latest
    currency (EUR) sorts before the other currency that year (USD) so that
    picking the MAX currency would give the wrong total.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0),
        (2, 'person2@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (2, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contribution_recur (id, contact_id, amount, currency, contribution_status_id, cancel_date) values
        (1, 1, 99.00, 'EUR', 5, NULL);
    """, """
    insert into civicrm_contribution (id, contact_id, contribution_recur_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, NULL, '2016-03-01', 5.00, 'aaa001', 1, 1),
        (2, 1, NULL, '2018-09-15', 20.00, 'bbb002', 1, 26),
        (3, 1, 1, '2020-01-10', 15.00, 'rec001', 1, 1),
        (6, 1, 1, '2019-05-05', 10.00, 'rec002', 1, 1),
        (7, 1, 1, '2020-01-05', 14.00, 'rec003', 1, 1),
        (8, 1, 1, '2020-01-03', 6.00, 'rec004', 1, 1),
        (9, 1, 1, '2019-12-31', 15.00, 'rec005', 1, 1),
        (10, 2, NULL, '2019-01-15', 5.00, 'eee005', 1, 26),
        (4, 2, NULL, '2016-06-01', 12.00, 'ccc003', 1, 26),
        (5, 2, NULL, '2019-02-20', 8.00, 'ddd004', 1, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 5.00, 'USD'),
        (2, 18.00, 'EUR'),
        (3, 15.00, 'EUR'),
        (6, 10.00, 'USD'),
        (7, 12.50, 'EUR'),
        (8, 6.00, 'USD'),
        (9, 15.00, 'EUR'),
        (10, 4.00, 'GBP'),
        (4, 12.00, 'USD'),
        (5, 7.00, 'GBP');
    """, """
    insert into civicrm_value_1_gift_data_7 (id, entity_id, channel) values
        (1, 2, 'Web'),
        (2, 3, 'Recurring'),
        (3, 6, 'OldRecurring');
    """, """
    insert into wmf_donor (entity_id, last_donation_amount, last_donation_usd, last_donation_currency, all_funds_last_donation_date, last_otg_donation_date) values
        (1, 15.00, 15.00, 'EUR', '2020-01-10', '2018-09-15'),
        (2, 7.00, 8.00, 'GBP', '2019-02-20', '2019-02-20');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select latest_currency, latest_currency_symbol, latest_native_amount, all_funds_latest_donation_date from silverpop_export order by contact_id")
    assert cursor.fetchone() == ('EUR', '€', Decimal('18.00'), datetime.datetime(2020, 1, 10))
    assert cursor.fetchone() == ('GBP', '£', Decimal('7.00'), datetime.datetime(2019, 2, 20))

    cursor.execute("""
        select both_funds_latest_donation_date, both_funds_overall_latest_donation_date,
               both_funds_latest_currency, both_funds_latest_currency_symbol,
               both_funds_latest_native_amount, both_funds_latest_donation_source,
               both_funds_overall_latest_currency, both_funds_overall_latest_currency_symbol,
               both_funds_overall_latest_native_amount, both_funds_overall_latest_donation_source,
               AF_recurring_latest_donation_date, AF_recurring_latest_currency,
               AF_recurring_latest_currency_symbol, AF_recurring_latest_native_amount,
               AF_recurring_latest_donation_source,
               both_funds_overall_latest_cy_native_total,
               both_funds_overall_latest_cy_count,
               both_funds_latest_donation_is_endowment
        from silverpop_export_view order by ContactID
    """)
    assert cursor.fetchone() == (
        '09/15/2018', '01/10/2020',
        'EUR', '€', Decimal('18.00'), 'Web',
        'EUR', '€', Decimal('15.00'), 'Recurring',
        '01/10/2020', 'EUR', '€', Decimal('15.00'), 'Recurring',
        Decimal('27.50'), 3,
        'Yes',
    )
    assert cursor.fetchone() == (
        '02/20/2019', '02/20/2019',
        'GBP', '£', Decimal('7.00'), '',
        'GBP', '£', Decimal('7.00'), '',
        '', '', '', Decimal('0.00'), '',
        Decimal('11.00'), 2,
        'No',
    )


def test_export_hash(testdb):
    '''
    Test that we export the contact_hash into silverpop_export.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, hash, modified_date) values
        (1, 'abfe829234baa87s76d', DATE_SUB(NOW(), INTERVAL 1 DAY));
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select contact_hash from silverpop_export")
    assert cursor.fetchone() == ('abfe829234baa87s76d',)


def test_bad_ct_country(testdb):
    '''
    Test that we use the Civi address in place of XX civicrm_contribution_tracking
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, '2015-01-03', 9.50, 'xyz123', 1, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 1000, 'JPY');
    """, """
    insert into civicrm_contribution_tracking (contribution_id, country) values
        (1, 'XX');
    """, """
    insert into civicrm_country (id, iso_code) values
        (1, 'PE');
    """, """
    insert into civicrm_address (contact_id, is_primary, country_id) values
        (1, 1, 1);
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select country from silverpop_export")
    assert cursor.fetchone() == ('PE',)


def test_missing_country_from_ct(testdb):
    '''
    Test that we use the latest CT country when address is missing
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, '2015-01-03', 9.50, 'xyz123', 1, 1);
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (2, 1, '2025-01-03', 9.50, 'abc456', 1, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 1000, 'JPY');
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (2, 1000, 'JPY');
    """, """
    insert into civicrm_contribution_tracking (contribution_id, country) values
        (1, 'PT');
    """, """
    insert into civicrm_contribution_tracking (contribution_id, country) values
        (2, 'ES');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select country from silverpop_export")
    assert cursor.fetchone() == ('ES',)


def test_exclusion(testdb):
    '''
    Test that we exclude former email addresses from the log table.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into log_civicrm_email (id, email, log_date) values
        (1, 'formerperson1@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (1, 'person1@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select email from silverpop_export")
    assert cursor.fetchone() == ('person1@localhost',)
    cursor.execute("select email from silverpop_excluded")
    assert cursor.fetchone() == ('formerperson1@localhost',)


def test_modified_date(testdb):
    '''
    Test that we only include / exclude contacts that have been modified between 7 days and 3 minutes ago.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (id, contact_id, email, is_primary, on_hold) values
        (1, 1, 'person1@localhost', 1, 0),
        (2, 2, 'person2@localhost', 1, 0),
        (3, 3, 'person3@localhost', 0, 0),
        (4, 4, 'person4@localhost', 0, 0),
        (5, 5, 'person5@localhost', 1, 0);
    """, """
    insert into log_civicrm_email (id, contact_id, email, log_date) values
        (1, 1, 'person1@localhost', DATE_SUB(NOW(), INTERVAL 1 MINUTE)),
        (2, 2, 'person2@localhost', DATE_SUB(NOW(), INTERVAL 8 DAY)),
        (3, 3, 'person3@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (4, 4, 'person4@localhost', DATE_SUB(NOW(), INTERVAL 8 DAY)),
        (5, 5, 'person5@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contact (id, modified_date) values
        (1, DATE_SUB(NOW(), INTERVAL 1 MINUTE)),
        (2, DATE_SUB(NOW(), INTERVAL 8 DAY)),
        (3, DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (4, DATE_SUB(NOW(), INTERVAL 8 DAY)),
        (5, DATE_SUB(NOW(), INTERVAL 1 DAY));
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select email from silverpop_export")
    assert cursor.fetchall() == (('person5@localhost',),)
    cursor.execute("select email from silverpop_excluded")
    assert cursor.fetchall() == (('person3@localhost',),)


def test_excluded(testdb):
    '''
    Test that we exclude all contacts that should be excluded, and only those that should be excluded.
    First test the full rebuild, where contacts are excluded no matter their modified date,
    then test the update with all the same data modified within the 7 day window.
    This covers all the excluded cases covered for update_suppression_list in test_exclusion and test_optin_negative_exclusion.
    '''
    conn, db_name = testdb
    fixture_queries = ["""
    insert into civicrm_email (id, contact_id, email, is_primary, on_hold) values
        (1, 1, 'person1@localhost', 1, 2), -- EXCL on_hold
        (2, 2, 'person2@localhost', 1, 0), -- EXCL is_opt_out
        (3, 3, 'person3@localhost', 1, 0), -- EXCL do_not_email
        (4, 4, 'person4@localhost', 1, 0), -- EXCL opt in = no
        (5, 5, 'person5@localhost', 1, 0), -- EXCL do not solicit
        (6, 6, 'person6@localhost', 1, 0), -- EXCL deleted contact
        (7, 7, 'person7@localhost', 0, 0), -- non-primary, but is primary for next, so not excluded
        (8, 8, 'person7@localhost', 1, 0),
        (9, 9, 'person9@localhost', 0, 0), -- EXCL non-primary, not primary for other
        (10, 10, 'person10@localhost', 1, 0), -- deleted but next with same email is not deleted, so not excluded
        (11, 11, 'person10@localhost', 1, 0),
        (12, 12, 'person12@localhost', 1, 0), -- deleted and opted out, but next with same email is not, so not excluded
        (13, 13, 'person12@localhost', 1, 0),
        -- 14 EXCL is only in log
        (15, 15, 'person4@localhost', 1, 0), -- also excluded because same email as #4 above
        -- 16 is only in log, not excluded as 17 below
        (17, 17, 'person17@localhost', 1, 0), -- not excluded, email previously shared with another contact
        -- 18 is only in log, not excluded as 19 below
        (19, 19, 'person19@localhost', 1, 0), -- not excluded, email previously shared with another contact
        (20, 20, 'person20@localhost', 1, 0), -- not excluded because is primary (but not modified in window)
        (21, 21, 'person20@localhost', 0, 0), -- not excluded, same email as above as non-primary, but contact modified in window
        (22, 22, 'person20@localhost', 0, 0), -- not excluded, same email as above as non-primary, but email log_date in window
        (23, 23, 'person23@localhost', 1, 0), -- primary email for next row
        (24, 24, 'person23@localhost', 0, 0), -- not excluded, same email as above as non-primary even opted out
        (99, 99, 'person99@localhost', 1, 0); -- included, making sure the highest id check doesn't affect the above
    """, """
    insert into log_civicrm_email (id, contact_id, email, log_date) values
        (1, 1, 'person1@localhost', DATE_SUB(NOW(), INTERVAL 1 MINUTE)),
        (2, 2, 'person2@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (3, 3, 'person3@localhost', DATE_SUB(NOW(), INTERVAL 10 YEAR)),
        (4, 4, 'person4@localhost', DATE_SUB(NOW(), INTERVAL 1 MINUTE)),
        (5, 5, 'person5@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (6, 6, 'person6@localhost', DATE_SUB(NOW(), INTERVAL 10 YEAR)),
        (7, 7, 'person7@localhost', DATE_SUB(NOW(), INTERVAL 1 MINUTE)),
        (8, 8, 'person7@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (9, 9, 'person9@localhost', DATE_SUB(NOW(), INTERVAL 10 YEAR)),
        (10, 10, 'person10@localhost', DATE_SUB(NOW(), INTERVAL 1 MINUTE)),
        (11, 11, 'person10@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (12, 12, 'person12@localhost', DATE_SUB(NOW(), INTERVAL 10 YEAR)),
        (13, 13, 'person12@localhost', DATE_SUB(NOW(), INTERVAL 1 MINUTE)),
        (14, 14, 'person14@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)), -- only in log
        (15, 15, 'person4@localhost', DATE_SUB(NOW(), INTERVAL 10 YEAR)),
        (16, 16, 'person17@localhost', DATE_SUB(NOW(), INTERVAL 100 DAY)), -- only in log for this contact, but email associated with another contact
        (17, 17, 'person17@localhost', DATE_SUB(NOW(), INTERVAL 100 DAY)),
        (18, 18, 'person19@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)), -- only in log for this contact (e.g. deleted) within the 7 day window, but email associated with another contact
        (19, 19, 'person19@localhost', DATE_SUB(NOW(), INTERVAL 100 DAY)),
        (20, 20, 'person20@localhost', DATE_SUB(NOW(), INTERVAL 100 DAY)),
        (21, 21, 'person20@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (22, 22, 'person20@localhost', DATE_SUB(NOW(), INTERVAL 100 DAY)),
        (23, 23, 'person23@localhost', DATE_SUB(NOW(), INTERVAL 100 DAY)),
        (24, 24, 'person23@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (99, 99, 'person99@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contact (id, modified_date, is_deleted, is_opt_out, do_not_email) values
        (1, DATE_SUB(NOW(), INTERVAL 1 MINUTE), 0, 0, 0),
        (2, DATE_SUB(NOW(), INTERVAL 1 DAY), 0, 1, 0), -- is_opt_out
        (3, DATE_SUB(NOW(), INTERVAL 10 YEAR), 0, 0, 1), -- do_not_email
        (4, DATE_SUB(NOW(), INTERVAL 1 MINUTE), 0, 0, 0),
        (5, DATE_SUB(NOW(), INTERVAL 1 DAY), 0, 0, 0),
        (6, DATE_SUB(NOW(), INTERVAL 10 YEAR), 1, 0, 0), -- deleted contact
        (7, DATE_SUB(NOW(), INTERVAL 1 MINUTE), 0, 0, 0),
        (8, DATE_SUB(NOW(), INTERVAL 1 DAY), 0, 0, 0),
        (9, DATE_SUB(NOW(), INTERVAL 10 YEAR), 0, 0, 0),
        (10, DATE_SUB(NOW(), INTERVAL 1 MINUTE), 1, 0, 0), -- deleted but next with same email is not deleted
        (11, DATE_SUB(NOW(), INTERVAL 1 DAY), 0, 0, 0),
        (12, DATE_SUB(NOW(), INTERVAL 10 YEAR ), 0, 0, 0),
        (13, DATE_SUB(NOW(), INTERVAL 1 MINUTE), 0, 0, 0),
        (15, DATE_SUB(NOW(), INTERVAL 10 YEAR), 0, 0, 0),
        (16, DATE_SUB(NOW(), INTERVAL 1 DAY), 0, 0, 0), -- this contact is modified within the 7 day window, but only has the email in the log_
        (17, DATE_SUB(NOW(), INTERVAL 10 YEAR), 0, 0, 0), -- this contact has the same email as the above used to have, but not modified in the window
        (18, DATE_SUB(NOW(), INTERVAL 100 DAY), 0, 0, 0),
        (19, DATE_SUB(NOW(), INTERVAL 100 DAY), 0, 0, 0),
        (20, DATE_SUB(NOW(), INTERVAL 100 DAY), 0, 0, 0),
        (21, DATE_SUB(NOW(), INTERVAL 100 DAY), 0, 0, 0),
        (22, DATE_SUB(NOW(), INTERVAL 1 DAY), 0, 0, 0),
        (23, DATE_SUB(NOW(), INTERVAL 100 DAY), 0, 0, 0),
        (24, DATE_SUB(NOW(), INTERVAL 1 DAY), 0, 1, 0),
        (99, DATE_SUB(NOW(), INTERVAL 1 DAY), 0, 0, 0);

    """, """
    insert into civicrm_value_1_communication_4 (id, entity_id, do_not_solicit, opt_in) values
        (1, 1, 0, NULL),
        (4, 4, 0, 0), -- opt in = no
        (5, 5, 1, 0); -- do not solicit
    """]

    expected = sorted([
        ('person1@localhost',),
        ('person2@localhost',),
        ('person3@localhost',),
        ('person4@localhost',),
        ('person5@localhost',),
        ('person6@localhost',),
        ('person9@localhost',),
        ('person14@localhost',),
    ])

    run_update_with_fixtures(testdb, rebuild_suppression=1, fixture_queries=fixture_queries)

    cursor = conn.db_conn.cursor()
    cursor.execute("select email from silverpop_excluded")
    assert sorted(cursor.fetchall()) == expected

    run_update_with_fixtures(testdb, rebuild_suppression=0, fixture_queries=fixture_queries + ["""
           update log_civicrm_email
           set log_date = DATE_SUB(NOW(), INTERVAL 3 DAY)
           where id not in (16, 17, 18, 19, 20, 21, 22, 23, 24); -- these matter when they were modified
       """, """
           update civicrm_contact
           set modified_date = DATE_SUB(NOW(), INTERVAL 3 DAY)
           where id not in (16, 17, 18, 19, 20, 21, 22, 23, 24);
       """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select email from silverpop_excluded")
    assert sorted(cursor.fetchall()) == expected


def test_optin_negative_exclusion(testdb):
    '''
    Test that we include contacts for opt in = Yes or Null and exclude them for opt in = No.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'optinnull@localhost', 1, 0),
        (2, 'optinone@localhost', 1, 0),
        (3, 'optinzero@localhost', 1, 0);
    """, """
    insert into log_civicrm_email (id, email, log_date) values
        (1, 'optinnull@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (2, 'optinone@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (3, 'optinzero@localhost', DATE_SUB(NOW(), INTERVAL 1 DAY));
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_value_1_communication_4 (entity_id, opt_in) values
        (2, 1),
        (3, 0);
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select count(email) from silverpop_export_view")
    assert cursor.fetchone() == (2,)
    cursor.execute("select count(email) from silverpop_excluded")
    assert cursor.fetchone() == (1,)
    cursor.execute("select email from silverpop_excluded order by id desc")
    assert cursor.fetchone() == ('optinzero@localhost',)


def test_employer_id_filter(testdb):
    '''
    Test that we only export employer ID and name when provided_by_donor is true
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
        insert into civicrm_relationship_type (id, name_a_b) values
            (4, 'Sibling of'),
            (5, 'Employee of');
        """, """
        insert into civicrm_contact (id, contact_type) values
            (1, 'Organization');
        """, """
        insert into civicrm_email (contact_id, email, is_primary, on_hold) values
            (2, 'nocustomfield@localhost', 1, 0),
            (3, 'customfieldone@localhost', 1, 0),
            (4, 'customfieldzero@localhost', 1, 0),
            (5, 'wrongrelationshiptype@localhost', 1, 0);
        """, """
        insert into civicrm_contact (id, employer_id, organization_name, modified_date) values
            (2, 1, 'Blah de Blah', DATE_SUB(NOW(), INTERVAL 1 DAY)),
            (3, 1, 'Blah de Blah', DATE_SUB(NOW(), INTERVAL 1 DAY)),
            (4, 1, 'Blah de Blah', DATE_SUB(NOW(), INTERVAL 1 DAY)),
            (5, 1, 'Blah de Blah', DATE_SUB(NOW(), INTERVAL 1 DAY));
        """, """
        insert into civicrm_relationship (id, contact_id_a, contact_id_b, relationship_type_id, is_active) values
            (1, 2, 1, 5, 1),
            (2, 3, 1, 5, 1),
            (3, 4, 1, 5, 1),
            (4, 5, 1, 4, 1);
        """, """
        insert into civicrm_value_relationship_metadata (entity_id, provided_by_donor) values
            (2, 1),
            (3, 0),
            (4, 1);
        """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select count(employer_id) from silverpop_export")
    assert cursor.fetchone() == (1,)
    cursor.execute("select employer_id, employer_name from silverpop_export where email='customfieldone@localhost'")
    assert cursor.fetchone() == (1, 'Blah de Blah',)


def test_multiple_recurring(testdb):
    """
    Test that we correctly calculate the number of active recurrings and the latest ID
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
        insert into civicrm_email (contact_id, email, is_primary, on_hold) values
            (1, 'person1@localhost', 1, 0);
        """, """
        insert into civicrm_contact (id, modified_date) values
            (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
        """, """
        insert into civicrm_contribution_recur (id, contact_id, amount, currency, contribution_status_id, cancel_date) values
            (1, 1, 1.01, 'USD', 5, NULL),
            (3, 1, 2.02, 'EUR', 5, NULL),
            (5, 1, 3.03, 'GBP', 3, '2023-05-11');
        """, """
        insert into civicrm_contribution (id, contact_id, contribution_recur_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
            (1, 1, 1, '2015-01-03', 1.01, 'xyz123', 1, 1),
            (2, 1, 3, '2016-05-05', 2.02, 'abc456', 1, 1),
            (3, 1, 3, '2017-05-05', 2.02, 'def789', 1, 1),
            (4, 1, 5, '2017-05-05', 3.03, 'ghi012', 1, 1),
            (5, 1, 5, '2017-05-05', 3.03, 'jkl345', 9, 1);
        """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select foundation_recurring_active_count, foundation_recurring_latest_contribution_recur_id from silverpop_export")
    assert cursor.fetchone() == (2, 3,)


def test_multiple_recurrings(testdb):
    """
    Test that we correctly calculate the number of active recurrings,
    the latest recur id and if the contact has active or any recurrings.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
        insert into civicrm_email (contact_id, email, is_primary, on_hold) values
            (1, 'person1@localhost', 1, 0),
            (2, 'person2@localhost', 1, 0);
        """, """
        insert into civicrm_contact (id, modified_date) values
            (1, DATE_SUB(NOW(), INTERVAL 1 DAY)),
            (2, DATE_SUB(NOW(), INTERVAL 1 DAY));
        """, """
        insert into civicrm_contribution_recur (id, contact_id, amount, currency, contribution_status_id) values
            (1, 1, 1.01, 'USD', 1),
            (3, 1, 2.02, 'EUR', 3),
            (5, 1, 3.03, 'GBP', 4),
            (7, 2, 4.04, 'USD', 5);
        """, """
        insert into civicrm_contribution (id, contact_id, contribution_recur_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
            (1, 1, 1, '2015-01-03', 1.01, 'xyz123', 1, 1),
            (2, 1, 3, '2016-05-05', 2.02, 'abc456', 1, 1),
            (3, 1, 3, '2020-05-05', 2.02, 'def789', 1, 1),
            (4, 1, 5, '2017-05-05', 3.03, 'ghi012', 1, 1),
            (5, 1, 5, '2017-05-05', 3.03, 'jkl345', 9, 1),
            (6, 2, 7, '2021-06-06', 4.04, 'mno678', 1, 1);
        """])

    cursor = conn.db_conn.cursor()
    cursor.execute("""
        select foundation_recurring_active_count, foundation_recurring_latest_contribution_recur_id,
               foundation_has_active_recurring_donation, foundation_has_recurred_donation
        from silverpop_export order by contact_id
    """)
    assert cursor.fetchone() == (0, 5, 0, 1)
    assert cursor.fetchone() == (1, 7, 1, 1)


def test_recurring_latest_donation_date_by_frequency(testdb):
    """
    foundation_recurring_month/year_latest_donation_date should be the latest
    receive_date of the contact's monthly / yearly recurring contributions, and
    blank when there are none of that frequency.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
        insert into civicrm_email (contact_id, email, is_primary, on_hold) values
            (1, 'bothfreq@localhost', 1, 0),
            (2, 'monthonly@localhost', 1, 0);
        """, """
        insert into civicrm_contact (id, modified_date)
        select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
        from civicrm_email;
        """, """
        insert into civicrm_contribution_recur (id, contact_id, amount, currency, contribution_status_id, cancel_date, frequency_unit) values
            (1, 1, 1.01, 'USD', 5, NULL, 'month'),
            (2, 1, 2.02, 'USD', 5, NULL, 'year'),
            (3, 2, 3.03, 'USD', 5, NULL, 'month');
        """, """
        insert into civicrm_contribution (id, contact_id, contribution_recur_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
            (1, 1, 1, '2020-01-01', 1.01, 'xyz123', 1, 1),
            (2, 1, 1, '2021-06-15', 1.01, 'abc456', 1, 1),
            (3, 1, 2, '2019-03-03', 2.02, 'def789', 1, 1),
            (4, 1, 2, '2022-12-25', 2.02, 'ghi012', 1, 1),
            (5, 2, 3, '2018-07-07', 3.03, 'jkl345', 1, 1);
        """])

    cursor = conn.db_conn.cursor()
    cursor.execute("""
        select AF_recurring_month_latest_donation_date,
               AF_recurring_year_latest_donation_date,
               AF_recurring_latest_donation_date
        from silverpop_export_view_full where email = 'bothfreq@localhost'
    """)
    assert cursor.fetchone() == ('06/15/2021', '12/25/2022', '12/25/2022')
    cursor.execute("""
        select AF_recurring_month_latest_donation_date,
               AF_recurring_year_latest_donation_date,
               AF_recurring_latest_donation_date
        from silverpop_export_view_full where email = 'monthonly@localhost'
    """)
    assert cursor.fetchone() == ('07/07/2018', '', '07/07/2018')


def test_recurring_latest_cancel_date(testdb):
    """
    AF_recurring_latest_cancel_date should be the latest cancel_date across all
    the contact's recurring contributions, and blank when none have been cancelled.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
        insert into civicrm_email (contact_id, email, is_primary, on_hold) values
            (1, 'twocancels@localhost', 1, 0),
            (2, 'nocancel@localhost', 1, 0);
        """, """
        insert into civicrm_contact (id, modified_date)
        select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
        from civicrm_email;
        """, """
        insert into civicrm_contribution_recur (id, contact_id, amount, currency, contribution_status_id, cancel_date) values
            (1, 1, 1.01, 'USD', 3, '2021-02-03'),
            (2, 1, 2.02, 'USD', 3, '2023-04-05'),
            (3, 1, 3.03, 'USD', 5, NULL),
            (4, 2, 4.04, 'USD', 5, NULL);
        """])

    cursor = conn.db_conn.cursor()
    cursor.execute("""
        select AF_recurring_latest_cancel_date
        from silverpop_export_view_full where email = 'twocancels@localhost'
    """)
    assert cursor.fetchone() == ('04/05/2023',)
    cursor.execute("""
        select AF_recurring_latest_cancel_date
        from silverpop_export_view_full where email = 'nocancel@localhost'
    """)
    assert cursor.fetchone() == ('',)


def test_recurring_upgrade_eligibility(testdb):
    """
    Test that we correctly calculate who is eligible for a recurring upgrade solicitation.
    PayPal donors are not, nor are donors with multiple recurrings or any upgrade activities.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
        insert into civicrm_payment_processor (id, name) values
            (1, 'adyen'),
            (2, 'paypal');
        """, """
        insert into civicrm_email (contact_id, email, is_primary, on_hold) values
            (1, 'paypaldonor@localhost', 1, 0),
            (2, 'adyendonor@localhost', 1, 0),
            (3, 'multipledonor@localhost', 1, 0),
            (4, 'alreadyupgraded@localhost', 1, 0),
            (5, 'annualdonor@localhost', 1, 0),
            (6, 'alreadydowngraded@localhost', 1, 0),
            (7, 'declinedupgrade@localhost', 1, 0),
            (8, 'upgradedlongago@localhost', 1, 0);
        """, """
        insert into civicrm_contact (id, modified_date)
        select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
        from civicrm_email;
        """, """
        insert into civicrm_contribution_recur (id, contact_id, amount, currency, contribution_status_id, frequency_unit, payment_processor_id ) values
            (1, 1, 1.01, 'USD', 5, 'month', 2),
            (2, 2, 2.02, 'EUR', 5, 'month', 1),
            (3, 3, 3.03, 'GBP', 5, 'month', 1),
            (4, 3, 4.04, 'PLN', 5, 'month', 1),
            (5, 4, 5.05, 'COP', 5, 'month', 1),
            (6, 5, 6.06, 'COP', 5, 'year', 1),
            (7, 6, 7.07, 'CAD', 5, 'month', 1),
            (8, 7, 8.08, 'NZD', 5, 'month', 1),
            (9, 8, 9.09, 'AUD', 5, 'month', 1);
        """, """
        insert into civicrm_contribution (id, contact_id, contribution_recur_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
            (1, 1, 1, '2015-01-03', 1.01, 'xyz123', 1, 1),
            (2, 2, 2, '2016-05-05', 2.02, 'abc456', 1, 1),
            (3, 3, 3, '2017-05-05', 3.03, 'def789', 1, 1),
            (4, 3, 4, '2017-05-05', 4.04, 'ghi012', 1, 1),
            (5, 4, 5, '2017-05-05', 5.05, 'jkl345', 1, 1),
            (6, 5, 6, '2017-05-05', 6.06, 'mno678', 1, 1),
            (7, 6, 6, '2017-05-05', 7.07, 'qrs901', 1, 1),
            (8, 7, 7, '2017-05-05', 8.08, 'tuv234', 1, 1),
            (9, 8, 8, '2017-05-05', 9.09, 'wxy567', 1, 1);
        """, """
        insert into civicrm_activity (id, activity_type_id, activity_date_time) values
            (1, 165, DATE_SUB(NOW(), INTERVAL 13 MONTH)),
            (2, 168, DATE_SUB(NOW(), INTERVAL 13 MONTH)),
            (3, 166, DATE_SUB(NOW(), INTERVAL 1 MONTH)),
            (4, 165, DATE_SUB(NOW(), INTERVAL 33 MONTH));
        """, """
        insert into civicrm_activity_contact (activity_id, contact_id) values
            (1, 4),
            (2, 6),
            (3, 7),
            (4, 8);
        """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select foundation_recurring_active_count, recurring_has_upgrade_activity from silverpop_export where contact_id=2")
    assert cursor.fetchone(), (1, 0,)
    cursor.execute("select ContactID, AF_recurring_eligible_for_upgrade from silverpop_export_view order by ContactID")
    assert cursor.fetchone() == (1, 'No',)
    assert cursor.fetchone() == (2, 'Yes',)
    assert cursor.fetchone() == (3, 'No',)
    assert cursor.fetchone() == (4, 'No',)
    assert cursor.fetchone() == (5, 'No',)
    assert cursor.fetchone() == (6, 'No',)
    assert cursor.fetchone() == (7, 'No',)
    assert cursor.fetchone() == (8, 'Yes',)


def test_merge_status(testdb):
    '''
    Test that we correctly merge status IDs
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'neworlybunt@localhost', 1, 0),
        (2, 'neworlybunt@localhost', 1, 0),
        (3, 'newordeeplapsed@localhost', 1, 0),
        (4, 'newordeeplapsed@localhost', 1, 0),
        (5, 'newornondonor@localhost', 1, 0),
        (6, 'newornondonor@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_contribution (id, contact_id, receive_date, total_amount, trxn_id, contribution_status_id, financial_type_id) values
        (1, 1, '2025-01-01', 10, 'xyz123', 1, 1),
        (2, 2, '2024-01-01', 9, 'nnn777', 1, 1),
        (3, 3, '2025-01-01', 10, 'aaa123', 1, 1),
        (4, 4, '2018-01-01', 9, 'bbb777', 1, 1),
        (5, 5, '2025-01-01', 10, 'ccc123', 1, 1);
    """, """
    insert into wmf_contribution_extra (entity_id, original_amount, original_currency) values
        (1, 10, 'USD'),
        (2, 9, 'USD'),
        (3, 10, 'USD'),
        (4, 9, 'USD'),
        (5, 10, 'USD');
    """, """
    insert into wmf_donor (entity_id, lifetime_including_endowment, last_donation_amount, last_donation_usd, last_donation_currency, first_donation_date, all_funds_last_donation_date, last_otg_donation_date, donor_status_id) values
        (1, 10.00, 10.00, 10.00, 'USD', '2025-01-01', '2025-01-01', '2025-01-01', 25),
        (2, 9.00, 9.00, 9.00, 'USD', '2024-01-01', '2024-01-01', '2024-01-01', 35),
        (3, 10.00, 10.00, 10.00, 'USD', '2025-01-01', '2025-01-01', '2025-01-01', 25),
        (4, 9.00, 9.00, 9.00, 'USD', '2024-01-01', '2018-01-01', '2018-01-01', 70),
        (5, 10.00, 10.00, 10.00, 'USD', '2025-01-01', '2025-01-01', '2025-01-01', 25),
        (6, 0.00, 0.00, 0.00, NULL, NULL, NULL, NULL, 1000);
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select count(*) from silverpop_export")
    assert cursor.fetchone() == (3,)
    cursor.execute("select ContactID, donor_status_id from silverpop_export_view order by ContactID")
    assert cursor.fetchone() == (1, 20)
    assert cursor.fetchone() == (3, 30)
    assert cursor.fetchone() == (5, 25)


def _run_status_merge_scenarios(testdb, donor_columns, result_columns, scenarios):
    '''
    Helper for the bitwise status-merge tests below. Each scenario is
    (email, [source statuses for each contact], expected status after merge).
    Each source status is written to both donor_status columns and checked on both outputs.
    '''
    conn, db_name = testdb

    emails, contacts, donors = [], [], []
    contact_id = 0
    for email, sources, _expected in scenarios:
        for source in sources:
            contact_id += 1
            emails.append(f"({contact_id}, '{email}@localhost', 1, 0)")
            contacts.append(f"({contact_id}, DATE_SUB(NOW(), INTERVAL 1 DAY))")
            # The same source status is written to every donor column.
            status_values = ", ".join([str(source)] * len(donor_columns))
            donors.append(f"({contact_id}, {status_values})")

    run_update_with_fixtures(testdb, fixture_queries=[
        "insert into civicrm_email (contact_id, email, is_primary, on_hold) values\n"
        + ",\n".join(emails) + ";",
        "insert into civicrm_contact (id, modified_date) values\n"
        + ",\n".join(contacts) + ";",
        f"insert into wmf_donor (entity_id, {', '.join(donor_columns)}) values\n"
        + ",\n".join(donors) + ";",
    ])

    cursor = conn.db_conn.cursor()
    for email, _sources, expected in scenarios:
        cursor.execute(
            f"select {', '.join(result_columns)} from silverpop_export_view"
            f" where email = '{email}@localhost'")
        assert cursor.fetchone() == tuple([expected] * len(result_columns)), email


def test_merge_status_overall(testdb):
    '''
    Test the bitwise merge and decode of donor_status_overall and
    donor_status_otg. The two fields share identical encode/decode logic, so
    each contact sets the same source status on both and both are asserted.
    '''
    scenarios = [
        # email, [source status per merged contact], expected decoded status
        # consecutive this year + any lower -> consecutive this year
        ('consec_this_plus_react_this', [10, 20], 10),
        # reactivated this year + new this year -> reactivated this year
        ('react_this_plus_new_this', [20, 30], 20),
        # reactivated this year + any last year status -> consecutive this year
        ('react_this_plus_consec_last', [20, 40], 10),
        # reactivated this year + any lapsed status -> reactivated this year
        ('react_this_plus_deep_lapsed', [20, 80], 20),
        # new this year + any last year status -> consecutive this year
        ('new_this_plus_new_last', [30, 60], 10),
        # new this year + any lapsed status -> reactivated this year
        ('new_this_plus_lapsed', [30, 70], 20),
        # consecutive last year + any lower -> consecutive last year
        ('consec_last_plus_lapsed', [40, 70], 40),
        # reactivated last year + lapsed -> consecutive last year
        ('react_last_plus_lapsed', [50, 70], 40),
        # reactivated last year + new last year -> reactivated last year
        ('react_last_plus_new_last', [50, 60], 50),
        # reactivated last year + deep/ultra lapsed -> reactivated last year
        ('react_last_plus_deep_lapsed', [50, 80], 50),
        # new last year + lapsed -> consecutive last year
        ('new_last_plus_lapsed', [60, 70], 40),
        # new last year + deep/ultra lapsed -> reactivated last year
        ('new_last_plus_deep_lapsed', [60, 80], 50),
        # lapsed + any lower -> lapsed
        ('lapsed_plus_deep', [70, 80], 70),
        # deep lapsed + any lower -> deep lapsed
        ('deep_plus_ultra', [80, 90], 80),
        # ultra lapsed + any lower -> the same status
        ('ultra_plus_non_donor', [90, 99], 90),
        # new last year only -> new last year
        ('new_last_only', [60], 60),
    ]
    _run_status_merge_scenarios(
        testdb,
        donor_columns=['donor_status_overall', 'donor_status_otg'],
        result_columns=['donor_status_overall', 'donor_status_otg'],
        scenarios=scenarios,
    )


def test_merge_status_recurring(testdb):
    '''
    Test the bitwise merge and decode of donor_status_recur_overall,
    donor_status_recur_month and donor_status_recur_year. The three fields
    share identical encode/decode logic, so each contact sets the same source
    status on all of them and all are asserted.
    '''
    scenarios = [
        # email, [source status per merged contact], expected decoded status
        # active + any other status -> active
        ('active_plus_cancelled', [15, 65], 15),
        # new + a non-active status -> active
        ('new_plus_paused', [25, 35], 15),
        # new + active -> active
        ('new_plus_active', [25, 15], 15),
        # any status + never -> the same status
        ('new_plus_never', [25, 95], 25),
        # paused + any lower -> paused
        ('paused_plus_failing', [35, 45], 35),
        # failing + any lower -> failing
        ('failing_plus_failed', [45, 55], 45),
        # failed + cancelled -> failed
        ('failed_plus_cancelled', [55, 65], 55),
        # cancelled + never -> cancelled
        ('cancelled_plus_never', [65, 95], 65),
    ]
    _run_status_merge_scenarios(
        testdb,
        donor_columns=['donor_status_recur_overall', 'donor_status_recur_month', 'donor_status_recur_year'],
        result_columns=['donor_status_recur_overall', 'donor_status_recur_month', 'donor_status_recur_year'],
        scenarios=scenarios,
    )


def test_direct_mail(testdb):
    '''
    Test that we get the most recent direct mail appeal code, if it was within the last 12 months.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0),
        (2, 'person2@localhost', 1, 0),
        (3, 'person3@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_activity_contact (activity_id, contact_id, record_type_id) values
        (1, 1, 3),
        (2, 1, 3),
        (3, 2, 3);
    """, """
    insert into civicrm_activity (id, activity_type_id, status_id, activity_date_time) values
        (1, 181, 2, DATE_SUB(NOW(), INTERVAL 11 MONTH)),
        (2, 181, 2, DATE_SUB(NOW(), INTERVAL 1 DAY)),
        (3, 181, 2, DATE_SUB(NOW(), INTERVAL 13 MONTH));
    """, """
    insert into civicrm_value_direct_mail_data (id, entity_id, direct_mail_appeal) values
        (1, 1, 'ABC'),
        (2, 2, 'DEF'),
        (3, 3, 'XYZ');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select direct_mail_latest_appeal from silverpop_export_view WHERE email = 'person1@localhost'")
    assert cursor.fetchone() == ('DEF',)
    cursor.execute("select direct_mail_latest_appeal from silverpop_export_view WHERE email = 'person2@localhost'")
    assert cursor.fetchone() == (None,)
    cursor.execute("select direct_mail_latest_appeal from silverpop_export_view WHERE email = 'person3@localhost'")
    assert cursor.fetchone() == (None,)


def test_leadgen(testdb):
    '''
    Test that we get the most recent leadgen activity for a contact.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_activity_contact (activity_id, contact_id, record_type_id) values
        (1, 1, 3),
        (2, 1, 3);
    """, """
    insert into civicrm_activity (id, activity_type_id, status_id, activity_date_time) values
        (1, 222, 2, '2024-05-01 10:00:00'),
        (2, 222, 2, '2024-06-15 10:00:00');
    """, """
    insert into civicrm_value_source (id, entity_id, source) values
        (1, 1, 'old campaign'),
        (2, 2, 'new campaign');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select leadgen_submit_date, leadgen_source from silverpop_export_view WHERE email = 'person1@localhost'")
    assert cursor.fetchone() == ('06/15/2024', 'new campaign')


def test_sms_donateform_optin(testdb):
    '''
    Test that we get the most recent SMS consent activity for a contact where the
    consent source was the donation form.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0),
        (2, 'person2@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_activity (id, activity_type_id, status_id, activity_date_time) values
        (1, 182, 2, '2024-05-01 10:00:00'),
        (2, 182, 2, '2024-06-15 10:00:00'),
        (3, 182, 2, '2024-06-15 10:00:00');
    """, """
    insert into civicrm_activity_contact (activity_id, contact_id, record_type_id) values
        (1, 1, 1),
        (2, 1, 1),
        (3, 2, 1);
    """, """
    insert into civicrm_value_sms_consent_52 (id, entity_id, consent_source_485) values
        (1, 1, 2),
        (2, 2, 2),
        (3, 3, 1); -- not Donation Form
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select sms_donateform_optin_date from silverpop_export_view WHERE email = 'person1@localhost'")
    assert cursor.fetchone() == ('06/15/2024',)
    cursor.execute("select sms_donateform_optin_date from silverpop_export_view WHERE email = 'person2@localhost'")
    assert cursor.fetchone() == ('',)


def test_double_opt_in(testdb):
    '''
    Test that we set double_opt_in_activity = 1 if an activity exists for the email,
    including when it is on another contact sharing the email rather than the master contact.
    '''
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
    insert into civicrm_email (contact_id, email, is_primary, on_hold) values
        (1, 'person1@localhost', 1, 0),
        (2, 'person2@localhost', 1, 0),
        (3, 'person3@localhost', 1, 0),
        (4, 'shared@localhost', 1, 0),
        (5, 'shared@localhost', 1, 0);
    """, """
    insert into civicrm_contact (id, modified_date)
    select distinct contact_id, DATE_SUB(NOW(), INTERVAL 1 DAY)
    from civicrm_email;
    """, """
    insert into civicrm_activity_contact (activity_id, contact_id, record_type_id) values
        (1, 2, 3),
        (2, 3, 3),
        (3, 5, 3);
    """, """
    insert into civicrm_activity (id, activity_type_id, status_id, activity_date_time, subject) values
        (1, 220, 2, DATE_SUB(NOW(), INTERVAL 1 MONTH), 'person2@localhost'),
        (2, 220, 2, DATE_SUB(NOW(), INTERVAL 1 MONTH), 'nottherightemail@localhost'),
        (3, 220, 2, DATE_SUB(NOW(), INTERVAL 1 MONTH), 'shared@localhost');
    """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select email, ContactID, double_opt_in_activity from silverpop_export_view order by email")
    assert cursor.fetchall() == (
        ('person1@localhost', 1, 'No'),
        ('person2@localhost', 2, 'Yes'),
        ('person3@localhost', 3, 'No'),
        # The activity is on contact 5, but contact 4 is the master contact
        ('shared@localhost', 4, 'Yes'),
    )


def test_opted_out_email_but_sms_consent_included(testdb):
    """
    Test that a contact with an opted-out email but a phone + phone consent
    is still included in the export.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=[
        # Primary email for the contact
        """
        insert into civicrm_email (contact_id, email, is_primary, on_hold) values
            (1, 'smsconsent@localhost', 1, 0);
        """,
        # Contact modified recently so they are within the incremental window
        """
        insert into civicrm_contact (id, modified_date) values
            (1, DATE_SUB(NOW(), INTERVAL 1 DAY));
        """,
        # Email communication preference: explicitly opted out (opt_in = 0)
        """
        insert into civicrm_value_1_communication_4 (entity_id, opt_in) values
            (1, 0);
        """,
        # Phone number on the contact
        """
        insert into civicrm_phone (contact_id, phone_numeric) values
            (1, '15551234567');
        """,
        # Phone consent: opted in for SMS on that phone number
        """
        insert into civicrm_phone_consent (phone_number, opted_in) values
            ('15551234567', 1);
        """
    ])

    cursor = conn.db_conn.cursor()

    # They should still be included in the export despite the email opt-out,
    # because sms_consent = 1 causes the OR branch in the export query to pass.
    cursor.execute("select email, opted_in from silverpop_export")
    row = cursor.fetchone()
    assert row == ('smsconsent@localhost', 0)

    # And for extra safety, make sure we only exported this one contact.
    cursor.execute("select count(*) from silverpop_export")
    assert cursor.fetchone() == (1,)


def test_is_eligible_for_donor_portal(testdb):
    """
    Requires segment > 300, not 990 and not null
    English language, and no active recurring with gateway = paypal or paypal_ec.
    """
    conn, db_name = testdb

    run_update_with_fixtures(testdb, fixture_queries=["""
        insert into civicrm_email (contact_id, email, is_primary, on_hold) values
            (1, 'nopaypal@localhost', 1, 0),
            (2, 'oldpaypal@localhost', 1, 0),
            (3, 'inactivepaypal@localhost', 1, 0),
            (4, 'wronglang@localhost', 1, 0),
            (5, '100segment@localhost', 1, 0),
            (6, 'basecase@localhost', 1, 0),
            (7, 'nondonor@localhost', 1, 0);
        """, """
        insert into civicrm_contact (id, modified_date, preferred_language) values
            (1, DATE_SUB(NOW(), INTERVAL 1 DAY), 'en_US'),
            (2, DATE_SUB(NOW(), INTERVAL 1 DAY), 'en_GB'),
            (3, DATE_SUB(NOW(), INTERVAL 1 DAY), 'en_CA'),
            (4, DATE_SUB(NOW(), INTERVAL 1 DAY), 'fr_CA'),
            (5, DATE_SUB(NOW(), INTERVAL 1 DAY), 'en_CA'),
            (6, DATE_SUB(NOW(), INTERVAL 1 DAY), 'en_US'),
            (7, DATE_SUB(NOW(), INTERVAL 1 DAY), 'en_US');
        """, """
        insert into wmf_donor (entity_id, donor_segment_overall) values
            (1, 400),
            (2, 400),
            (3, 400),
            (4, 400),
            (5, 100),
            (6, 700),
            (7, 990);
        """, """
        insert into civicrm_contribution_recur (id, contact_id, amount, currency, contribution_status_id, cancel_date, payment_processor_id) values
            -- contact 1: single active recur, adyen
            (1, 1, 1.00, 'USD', 5, NULL, 1),
            -- contact 2: two active recurs, one gravy and one paypal_ec
            (2, 2, 2.00, 'USD', 5, NULL, 19),
            (3, 2, 2.00, 'USD', 5, NULL, 14),
            -- contact 3: one active recur (gravy) + one cancelled recur (paypal)
            (4, 3, 3.00, 'USD', 5, NULL, 19),
            (5, 3, 3.00, 'USD', 3, '2023-06-01', 13),
            -- contact 4: active adyen recur, wrong language
            (6, 4, 1.00, 'USD', 5, NULL, 1);
        """])

    cursor = conn.db_conn.cursor()
    cursor.execute("select is_eligible_for_donor_portal from silverpop_export_view where email = 'nopaypal@localhost'")
    assert cursor.fetchone() == ("Yes",)
    cursor.execute("select is_eligible_for_donor_portal from silverpop_export_view where email = 'oldpaypal@localhost'")
    assert cursor.fetchone() == ("No",)
    cursor.execute("select is_eligible_for_donor_portal from silverpop_export_view where email = 'inactivepaypal@localhost'")
    assert cursor.fetchone() == ("Yes",)
    cursor.execute("select is_eligible_for_donor_portal from silverpop_export_view where email = 'wronglang@localhost'")
    assert cursor.fetchone() == ("No",)
    cursor.execute("select is_eligible_for_donor_portal from silverpop_export_view where email = '100segment@localhost'")
    assert cursor.fetchone() == ("No",)
    cursor.execute("select is_eligible_for_donor_portal from silverpop_export_view where email = 'basecase@localhost'")
    assert cursor.fetchone() == ("Yes",)
    cursor.execute("select is_eligible_for_donor_portal from silverpop_export_view where email = 'nondonor@localhost'")
    assert cursor.fetchone() == ("No",)


def run_update_with_fixtures(testdb, fixture_path=None, fixture_queries=None, rebuild_suppression=0):
    conn, db_name = testdb

    with mock.patch("database.db.Connection") as MockConnection:

        # Always return our test database connection.
        MockConnection.return_value = conn

        with mock.patch("process.globals.get_config") as MockConfig:
            # Point all config at our test database.
            MockConfig().civicrm_db.db = db_name
            MockConfig().silverpop_db.db = db_name
            MockConfig().log_civicrm_db.db = db_name
            MockConfig().offset_in_days = 7

            # Silence predictable warnings about "if not exists" table stuff.
            warnings.filterwarnings('ignore', category=pymysql.Warning)

            # Create fixtures
            tests_dir = os.path.dirname(__file__)
            script_path = os.path.join(tests_dir, "minimal_schema.sql")
            database.db.run_script(script_path)

            parent_dir = os.path.dirname(os.path.dirname(__file__))
            script_path = os.path.join(parent_dir, "silverpop_countrylangs.sql")
            database.db.run_script(script_path)

            if fixture_path:
                database.db.run_script(fixture_path)

            if fixture_queries:
                for statement in fixture_queries:
                    conn.execute(statement)

            # Reenable warnings
            warnings.filterwarnings('default', category=pymysql.Warning)

            drop_queries = silverpop_export.update.load_queries('drop_schema.sql')
            silverpop_export.update.run_queries(conn, drop_queries)

            drop_incremental_queries = silverpop_export.update.load_queries('drop_incremental_schema.sql')
            silverpop_export.update.run_queries(conn, drop_incremental_queries)

            rebuild_queries = silverpop_export.update.load_queries('rebuild_schema.sql')
            silverpop_export.update.run_queries(conn, rebuild_queries)

            staging_update_queries = silverpop_export.update.load_queries('update_silverpop_staging.sql')
            silverpop_export.update.run_queries(conn, staging_update_queries)

            update_queries = silverpop_export.update.load_queries('update_table.sql')
            silverpop_export.update.run_queries(conn, update_queries)

            if rebuild_suppression:
                update_suppression_queries = silverpop_export.update.load_queries('rebuild_suppression_list.sql')
            else:
                update_suppression_queries = silverpop_export.update.load_queries('update_suppression_list.sql')
            silverpop_export.update.run_queries(conn, update_suppression_queries)
