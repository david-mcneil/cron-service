# Behavior

What callers, targets and operators can rely on. The [README](../README.md) describes the API in full. This file holds what must not break.

Each statement names the tests that check it. "Not tested" means that nothing would notice if it broke.

## Delivering

| ID | Promise | Tests |
|---|---|---|
| B-DEL-1 | An accepted schedule survives the crash of any server. No operator has to do anything. | `every_promise_holds_despite_faults`, `a_schedule_outlives_the_server_that_accepted_it`, `no_sequence_breaks_a_promise_about_a_one_time_event` |
| B-DEL-2 | An event is delivered at least once, or fails for a reason that the schedule shows: its target refused it, its attempts ran out, or it got too old. | `every_promise_holds_despite_faults`, `a_refused_event_fails_without_a_retry`, `an_expired_event_says_whether_it_may_have_arrived` |
| B-DEL-3 | An event is never sent before its time. | `every_promise_holds_despite_faults`, `nothing_starts_before_it_is_due`, `no_sequence_breaks_a_promise_about_a_one_time_event` |
| B-DEL-4 | An event is never attempted more often than the caller allowed. With no retries allowed, it is attempted at most once. | `every_promise_holds_despite_faults`, `a_claim_counts_as_an_attempt`, `no_sequence_breaks_a_promise_about_a_one_time_event`, `no_sequence_breaks_a_promise_about_a_recurring_schedule` |
| B-DEL-5 | Every attempt of an event carries the same `Idempotency-Key`. Every run has its own. | `a_failed_delivery_is_retried_with_the_same_event_id`, `sends_the_input_with_identifying_headers` |
| B-DEL-6 | A one-time event that has been canceled is not attempted afterward. | `every_promise_holds_despite_faults`, `a_canceled_event_is_not_delivered`, `no_sequence_breaks_a_promise_about_a_one_time_event` |
| B-DEL-7 | A 2xx answer accepts an event. Status 408, 409, 425, 429 and 5xx and connection errors lead to a retry. Any other answer is final. | `statuses_decide_whether_to_retry`, `slow_and_unreachable_targets_are_temporary_failures` |
| B-DEL-8 | Events can arrive more than once and in any order. Callers are told so. | Documented, nothing to test |
| B-DEL-9 | The service never deletes a schedule that has work left, or its input. One that has finished can be read for the time of L-DEL-11, and is deleted after that. | `no_schedule_can_be_deleted`, `no_schedule_with_work_left_can_be_replaced`, `no_schedule_with_work_left_can_expire`, `an_input_that_its_schedule_refers_to_cannot_be_lost`, `an_input_is_kept_for_as_long_as_its_schedule_goes_on` |
| B-DEL-10 | A tenant that has given a URL for messages is told of every schedule that gets into its list of failures. The message comes up to 3 minutes later, or when L-FIX-54 allows the next one. If the URL does not accept it, it is sent again until the URL does, or until the failures have left the list after 7 days. If a failure takes longer than L-FIX-53 to get into its index, a message can miss it, and the list still has it. | `every_promise_holds_despite_faults`, `no_failure_is_forgotten`, `a_tenant_gets_a_message_about_a_failure`, `a_tenant_is_told_everything_once_its_url_works_again`, `a_tenant_is_told_what_an_outage_prevented`, `a_setting_is_found_in_the_due_index_while_a_check_is_planned` |
| B-DEL-11 | Many failures make few messages. One tells of everything since the last, and the next comes at least L-FIX-54 later. | `ten_thousand_failures_make_one_message`, `messages_are_at_least_five_minutes_apart`, `a_schedule_that_goes_on_failing_is_named_once_until_it_recovers` |
| B-DEL-12 | An endpoint that keeps failing is paused, for one tenant. On each server, one event at a time then tries it, and the others wait without using up attempts. They are sent once the endpoint answers, and those that get too old meanwhile fail. Other paths at the same host are not paused. A server that cannot reach the endpoint while another one can stops holding its events back. | `an_endpoint_that_is_down_gets_few_requests`, `events_outlast_an_outage_of_their_endpoint`, `an_endpoint_that_is_down_delays_no_others_at_its_host`, `a_few_bad_events_delay_no_others`, `one_event_at_a_time_tries_an_endpoint_that_keeps_failing`, `a_server_without_a_network_does_not_fail_its_events`, `an_endpoint_that_works_elsewhere_is_not_paused_for_a_while`, `an_endpoint_is_paused_after_several_different_events_have_failed`, `tries_get_rarer_until_there_is_one_a_minute` |

## Time

| ID | Promise | Tests |
|---|---|---|
| B-TIME-1 | While there are free slots, events start at their fire time, and not at the next poll. | `events_start_on_time` |
| B-TIME-2 | An event starts inside its window, or inside its minute if it has none, even if a server crashes at the worst moment. This holds for events created before the last 30 seconds of the window. | `events_stay_in_their_window_when_a_server_crashes`, `fire_times_cover_the_window_except_its_last_30_seconds` |
| B-TIME-3 | An event created up to two minutes late is accepted and sent at once. | `accepts_requests_until_shortly_after_the_window_closes` |
| B-TIME-4 | A `cron` rule follows the clocks of its zone. A time that is skipped is left out, and a time that comes twice counts once. | `a_skipped_time_is_left_out_and_a_repeated_one_runs_once`, `agrees_with_a_search_in_every_zone` |
| B-TIME-5 | Events without a window are spread at random over the first 30 seconds of their minute. One for the minute that has begun fires at once. All runs of a schedule fire equally long after their times. | `the_events_of_a_minute_are_spread_over_half_of_it`, `without_a_window_events_are_spread_over_half_of_their_minute`, `an_event_for_the_minute_that_has_begun_fires_at_once` |

## Recurring schedules

| ID | Promise | Tests |
|---|---|---|
| B-REC-1 | Runs of one schedule never overlap. | `recurring_schedules_run_every_time_despite_faults`, `a_new_timing_does_not_overlap_with_the_attempt_in_progress`, `a_second_new_timing_does_not_overlap_with_the_attempt_in_progress`, `no_sequence_breaks_a_promise_about_a_recurring_schedule`, `no_sequence_breaks_a_promise_when_the_times_change`, `no_sequence_breaks_a_promise_when_the_times_change_twice` |
| B-REC-2 | A crash or a failed run never ends the series. | `recurring_schedules_run_every_time_despite_faults`, `a_run_is_followed_by_the_next`, `no_sequence_breaks_a_promise_about_a_recurring_schedule` |
| B-REC-3 | After an outage, only the latest missed run is made up for. The others are counted and logged, and the schedule says how many it missed. | `only_the_latest_missed_run_is_made_up_for`, `runs_that_an_outage_leaves_out_are_counted` |
| B-REC-4 | An update does not lose the outcome of an attempt in progress. | `an_update_does_not_lose_the_outcome_of_the_attempt_in_progress`, `a_new_timing_does_not_lose_the_outcome_of_the_attempt_in_progress`, `no_sequence_breaks_a_promise_when_the_times_change`, `no_sequence_breaks_a_promise_when_the_times_change_twice` |
| B-REC-5 | An update that changes only the end keeps the present run. A run that any other update leaves out is counted and logged. | `only_an_update_of_other_times_than_the_end_leaves_out_a_run`, `a_new_end_leaves_the_run_as_it_is_unless_it_is_before_the_run`, `runs_that_an_update_leaves_out_are_counted` |
| B-REC-6 | A recurring schedule gets into the tenant's list of failures when a run fails or is missed. It gets there again with the first failure after a run that went well or after an update, and about once a day while it goes on failing. | `a_run_that_fails_or_is_missed_gets_its_schedule_into_the_list_of_failures`, `a_schedule_that_keeps_failing_is_news_about_once_a_day`, `a_failure_after_an_update_is_news`, `no_sequence_breaks_a_promise_about_a_recurring_schedule` |

## Between tenants

| ID | Promise | Tests |
|---|---|---|
| B-TEN-1 | A tenant cannot see or change the schedules of another. | `a_tenant_cannot_reach_the_schedules_of_another`, `stopping_ends_every_schedule_of_the_tenant_and_no_other`, `a_key_belongs_to_one_tenant` |
| B-TEN-2 | A backlog or a slow target of one tenant does not delay the events of the others. | `a_backlog_does_not_delay_other_tenants_when_its_target_is_slow`, `a_tenant_with_a_backlog_does_not_block_others`, `turns_are_fair` |
| B-TEN-3 | A target that hangs does not hold up the other targets of its tenant for longer than one delivery timeout. With more hanging targets than slots, the others still get an equal share of the attempts. | `hanging_targets_do_not_delay_the_other_targets_of_their_tenant`, `many_hanging_targets_delay_the_others_by_one_timeout`, `more_hanging_targets_than_slots_leave_the_others_their_share` |
| B-TEN-4 | A host that many tenants use and that hangs does not delay events for other hosts. This does not hold for four or more such hosts at once. | `a_popular_host_that_hangs_does_not_delay_events_for_others` |
| B-TEN-5 | The schedules of a tenant with work left can have about as many runs in a day as L-API-7 says, and a tenant can have about as many stored schedules as L-API-8 says. Beyond that, a create call, or an update that adds runs, is refused with `TOO_MANY_SCHEDULES`, and nothing that was accepted changes. Repeating a call that was accepted before still works. | `the_schedules_of_a_tenant_cannot_have_more_runs_than_its_limit`, `a_frequent_schedule_counts_for_all_runs_of_a_day`, `an_update_cannot_add_more_runs_than_the_limit`, `servers_see_the_runs_that_others_have_allowed`, `many_calls_at_once_cannot_go_over_the_limit`, `no_day_has_more_runs_than_expected`, `a_tenant_cannot_fill_the_store_with_finished_schedules`, `a_tenant_learns_that_its_schedules_have_too_many_runs` |

## The API

| ID | Promise | Tests |
|---|---|---|
| B-API-1 | Every call can be repeated safely after a timeout or status 503. Creating is recognized by its `ClientToken`. | `a_repeated_create_call_is_recognized`, `an_update_can_be_repeated_after_the_input_was_given_more_time`, `canceling_twice_gives_the_same_answer`, `a_call_can_be_repeated_after_its_target_was_removed`, `a_schedule_needs_a_url_that_events_can_go_to` |
| B-API-2 | Success is reported only after the change has been stored. | Not tested on its own; `every_promise_holds_despite_faults` would find lost schedules |
| B-API-3 | A server beyond its limits answers 503 at once and stays healthy. A tenant beyond its limits gets 429. | `a_full_server_sheds_load_and_stays_healthy`, `a_tenant_over_its_rate_is_turned_away`, `an_error_says_who_has_too_many_codes_in_progress` |
| B-API-4 | Unknown fields are errors, so that a misspelled one is noticed. An array in place of an object is an error too, and so is a query on a call that takes none. | `unknown_fields_are_errors`, `an_array_is_no_object`, `a_word_is_a_text`, `a_query_that_a_call_does_not_take_is_an_error` |
| B-API-5 | An error says what the caller can do about it, in JSON. | `bad_requests_get_a_clear_answer`, `a_badly_encoded_name_gets_a_json_error` |
| B-API-6 | Every error has a `Reason`, one for each case in which a client would do something else. A reason keeps its name, its meaning and its status codes. The README lists all of them, and new ones can be added. The wording of a message can change. | `an_error_keeps_its_reason`, and `check.py` for the list |
| B-API-7 | A URL is used as its caller wrote it. One that would have to be repaired first is an error, and so is one with a host name that cannot be looked up. | `a_url_is_not_repaired`, `a_name_that_cannot_be_looked_up_is_refused` |
| B-API-8 | Whatever a request contains, the answer has a clear status and is small if it is an error. The call makes few reads and writes, and the service does not fail. | `any_call_gets_a_clear_answer_and_costs_little` |
| B-API-9 | [The API page](../api.html) says for each call what it takes and returns, what it guarantees, how it can fail, what it costs and what its limits are. [openapi.json](../openapi.json) describes the same calls for tools. | `the_page_has_every_call`, `the_page_says_what_each_call_costs_and_how_it_can_fail`, `the_page_has_every_field`, `the_page_has_the_limits`, `the_openapi_file_describes_the_api` |

## Protection against callers

| ID | Promise | Tests |
|---|---|---|
| B-SEC-1 | A caller cannot make the service connect to an address that is not public. This is checked on the addresses of the connection itself, at every attempt. | `addresses_that_are_not_public_are_refused`, `a_name_that_resolves_to_a_private_address_is_refused`, `the_policy_is_checked_again_at_delivery`, `a_schedule_needs_a_url_that_events_can_go_to`, `a_url_that_events_cannot_go_to_is_no_target`, `no_url_leads_into_the_network_of_the_service` |
| B-SEC-2 | Redirects are not followed. | `redirects_are_not_followed` |
| B-SEC-3 | Errors do not reveal which names exist in the network of the service. | `an_error_says_what_is_wrong_with_the_target` |
| B-SEC-4 | API keys are stored only as hashes. Keys, the inputs of events and the URLs of targets are never logged. Only the host of a target is. | `nothing_secret_is_logged`, and for the keys in the configuration `a_key_is_checked_and_never_shown` and `a_mistake_in_the_file_does_not_show_its_keys` |
| B-SEC-5 | An operator can block a host and all names below it. No new schedule can use it, and no attempt is made for those that do. However a URL writes the host, the rule counts, and a rule that cannot be read blocks its host. An allowed host still needs a public address. | `an_operator_decides_which_hosts_can_be_used`, `a_schedule_needs_a_url_that_events_can_go_to`, `blocking_a_host_ends_the_attempts`, `the_most_specific_rule_counts`, `changed_rules_reach_every_server`, `a_host_has_one_form`, `hosts_that_no_rule_can_name_are_refused`, `a_damaged_rule_blocks_its_host`, `blocked_ranges_are_refused` |
| B-SEC-6 | Every request to a target is signed as Standard Webhooks describes. The secret is different for each tenant and each origin, and stays the same for as long as the key of the service does. | `a_target_can_check_who_sent_an_event`, `signatures_follow_the_specification`, `each_tenant_has_a_secret_for_each_origin`, `every_key_gives_a_signature` |
| B-SEC-7 | A tenant can have events and failure messages sent only to a URL where it has shown that it can read what arrives, to paths below it, and to hosts that the operator allows. | `events_go_only_to_targets_that_the_tenant_has_confirmed`, `a_url_for_messages_has_to_be_confirmed_like_a_target`, `a_url_covers_what_lies_below_it`, `a_url_with_a_query_covers_only_itself`, `a_pending_target_runs_out_and_a_confirmed_one_does_not`, `a_tenant_has_a_limited_number_of_targets`, `a_tenant_can_wait_for_a_few_codes_at_once`, `a_code_can_be_returned_even_if_the_target_refused_it` |
| B-SEC-8 | A tenant cannot use the registration of targets to flood a host with requests. | `a_host_gets_few_codes_however_many_are_asked_for`, `a_tenant_gets_few_codes_whatever_the_hosts_are`, `an_answer_says_when_a_host_can_get_another_code` |

## Operating

| ID | Promise | Tests |
|---|---|---|
| B-OPS-1 | Servers can be added, stopped and killed at any time. No shard is left without a server for longer than after one crash. | `no_shard_waits_longer_than_after_one_crash`, `a_new_server_gets_its_share_without_a_gap`, `the_others_take_over_after_a_crash` |
| B-OPS-2 | A failure never increases the load on the store. | `failing_writes_do_not_cause_more_load`, `an_idle_server_makes_the_same_few_calls_all_the_time` |
| B-OPS-3 | A wrong setting or a missing index stops a server when it starts. | `unknown_settings_are_errors`, `checking_access_finds_a_missing_index_and_changes_nothing`, `a_server_does_not_start_without_its_table` |
| B-OPS-4 | Old and new versions can run side by side. An older server refuses a schedule that it does not fully understand. | `reads_schedules_written_by_earlier_releases`, `a_schedule_with_an_unknown_field_is_refused` |
| B-OPS-5 | Logs that nobody reads do not stop a server. | `logs_that_nobody_reads_do_not_stop_a_server`, `a_stalled_reader_costs_lines_and_no_time` |
| B-OPS-6 | If a part of a server ends unexpectedly, the process exits, so that it can be replaced. | Not tested |
| B-OPS-7 | A planned stop makes no event late, as long as another server is running and can reach the table. The one exception is the deployment that adds shards, in which some shards can wait for up to 6 seconds. | `a_planned_stop_leaves_no_shard_without_a_holder`, `a_planned_stop_leaves_no_gap_if_the_others_fail_at_first`, `a_server_that_stops_hands_its_work_over`, `few_events_are_late_while_servers_are_replaced`, and for the exception `shards_in_use_have_a_holder_while_more_are_being_added` |
| B-OPS-8 | The log names a tenant that has more than 10,000 runs in a day on one server, once a day. Its events are delivered like all others. | `a_tenant_with_more_runs_than_agreed_is_named_once`, `runs_are_counted_for_each_tenant_and_day` |
| B-OPS-9 | A server does not start with a table that can be deleted by one command, or that cannot be restored to an earlier moment, unless the configuration allows it. A table that a server creates is protected from both. | `a_server_does_not_start_with_a_table_that_could_be_lost`, `a_table_that_a_server_creates_is_protected` |
| B-OPS-10 | A server can be told to do only one of its two tasks, taking calls of the API or sending events. Other servers with the same table do the other. A worker answers calls of the API with status 503, so a caller who reaches one tries again. | `one_server_takes_calls_and_another_sends_the_events`, `a_server_that_only_sends_events_says_that_it_has_no_api`, `a_server_with_one_role_does_not_start_with_a_store_of_its_own` |
| B-OPS-11 | The schedules of a tenant can be stopped only once the server knows of no API key of it. A program of the tenant could otherwise create new ones, and the operator would not notice. | `a_tenant_with_an_api_key_cannot_be_stopped`, `an_operator_can_list_and_stop_the_schedules_of_a_tenant` |
