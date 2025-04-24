<?php
session_start(); // Start session initially
require_once 'config.php'; // Now includes translation function 't()'

// --- Initialize variables for rendering ---
$render_results = null; $render_meta = null; $render_query_stats = null;
$render_php_elapsed = 0; $render_executed_query_id = null; $render_query_sql = null;
$from_ts_default = date('Y-m-d 08:00:00'); $to_ts_default = date('Y-m-d 08:01:59');
$form_from_ts = $from_ts_default; $form_to_ts = $to_ts_default;
$form_ip_sa_raw = ''; $form_ip_da_raw = ''; $form_bidirectional = false;
$form_ip_nsa_raw = ''; $form_port_sp_raw = ''; $form_port_dp_raw = '';
$form_posted_columns = ['*']; // Default to '*'
$error_message = null; $protocol_map = false;

// --- Check for flashed data from previous request (Success or Error) ---
if (isset($_SESSION['last_query_success']) && $_SESSION['last_query_success']) {
    $render_results = $_SESSION['last_query_results_data'] ?? null;
    $render_meta = $_SESSION['last_query_results_meta'] ?? null;
    $render_query_stats = $_SESSION['last_query_stats'] ?? null;
    $render_php_elapsed = $_SESSION['last_query_php_elapsed'] ?? 0;
    $render_executed_query_id = $_SESSION['last_executed_query_id'] ?? null;
    $render_query_sql = $_SESSION['last_query_sql'] ?? null;

    $last_form_data = $_SESSION['last_form_data'] ?? [];
    $form_from_ts = $last_form_data['from_ts'] ?? $from_ts_default;
    $form_to_ts = $last_form_data['to_ts'] ?? $to_ts_default;
    $form_ip_sa_raw = $last_form_data['ip_sa_raw'] ?? '';
    $form_ip_da_raw = $last_form_data['ip_da_raw'] ?? '';
    $form_bidirectional = $last_form_data['bidirectional'] ?? false;
    $form_ip_nsa_raw = $last_form_data['ip_nsa_raw'] ?? '';
    $form_port_sp_raw = $last_form_data['port_sp_raw'] ?? '';
    $form_port_dp_raw = $last_form_data['port_dp_raw'] ?? '';
    $form_posted_columns = $last_form_data['posted_columns'] ?? ['*'];

    // *** CRUCIAL: Clear session data AFTER loading it ***
    unset(
        $_SESSION['last_query_success'], $_SESSION['last_query_results_data'],
        $_SESSION['last_query_results_meta'], $_SESSION['last_query_stats'],
        $_SESSION['last_query_php_elapsed'], $_SESSION['last_executed_query_id'],
        $_SESSION['last_form_data'], $_SESSION['last_query_sql']
    );
} elseif (isset($_SESSION['error_message'])) {
    $error_message = $_SESSION['error_message'];
    $failed_form_data = $_SESSION['failed_post_data'] ?? [];
    $form_from_ts = $failed_form_data['from_ts'] ?? $from_ts_default;
    $form_to_ts = $failed_form_data['to_ts'] ?? $to_ts_default;
    $form_ip_sa_raw = $failed_form_data['ip_sa_raw'] ?? '';
    $form_ip_da_raw = $failed_form_data['ip_da_raw'] ?? '';
    $form_bidirectional = $failed_form_data['bidirectional'] ?? false;
    $form_ip_nsa_raw = $failed_form_data['ip_nsa_raw'] ?? '';
    $form_port_sp_raw = $failed_form_data['port_sp_raw'] ?? '';
    $form_port_dp_raw = $failed_form_data['port_dp_raw'] ?? '';
    $form_posted_columns = $failed_form_data['posted_columns'] ?? ['*'];

    unset($_SESSION['error_message'], $_SESSION['failed_post_data']);
}

// --- Perform DB Connection Check ---
$db_connection_check = check_clickhouse_connection();
$db_status_ok = $db_connection_check['status'];
$db_status_error_message = $db_connection_check['error'];

// --- Handle AJAX Query Cancellation ---
if (isset($_GET['action']) && $_GET['action'] == 'cancel' && isset($_GET['query_id'])) {
    session_write_close();
    header('Content-Type: application/json');
    $query_id_to_cancel = sanitize_string($_GET['query_id']);
    $response = ['success' => false, 'message' => ''];
    if (empty($query_id_to_cancel)) { $response['message'] = 'Missing query ID.'; echo json_encode($response); exit; }
    log_event('QUERY_CANCEL', 'ATTEMPT', t('log_cancel_attempt', ['query_id' => $query_id_to_cancel]));
    $kill_sql = "KILL QUERY WHERE query_id = '" . addslashes($query_id_to_cancel) . "' ASYNC";
    log_event('QUERY_CANCEL', 'SQL', t('log_sql_kill_query') . "\n" . $kill_sql);
    $kill_stats = null;
    $kill_result = execute_clickhouse_query($kill_sql, false, $kill_stats, null);
    if (is_array($kill_result) && isset($kill_result['error'])) { $error_msg = $kill_result['error']; $response['message'] = "Error sending KILL command: " . $error_msg; log_event('QUERY_CANCEL', 'FAIL', t('log_cancel_fail', ['query_id' => $query_id_to_cancel, 'error' => $error_msg])); }
    else { $response['success'] = true; $response['message'] = 'Cancellation request sent.'; log_event('QUERY_CANCEL', 'OK', t('log_cancel_ok', ['query_id' => $query_id_to_cancel])); }
    echo json_encode($response); exit;
}

// --- Handle Form Submission ---
if ($_SERVER['REQUEST_METHOD'] === 'POST') {
    // Clear previous results from session
    unset( $_SESSION['last_query_success'], $_SESSION['last_query_results_data'], $_SESSION['last_query_results_meta'], $_SESSION['last_query_stats'], $_SESSION['last_query_php_elapsed'], $_SESSION['last_executed_query_id'], $_SESSION['last_form_data'], $_SESSION['last_query_sql'] );
    unset($_SESSION['error_message'], $_SESSION['failed_post_data']);

    $start_time = microtime(true);
    // Retrieve and sanitize POST data
    $posted_from_ts_str = sanitize_string($_POST['from_ts'] ?? $from_ts_default); $posted_from_ts_str = str_replace('T', ' ', $posted_from_ts_str); if (strlen($posted_from_ts_str) == 16) $posted_from_ts_str .= ':00';
    $posted_to_ts_str = sanitize_string($_POST['to_ts'] ?? $to_ts_default); $posted_to_ts_str = str_replace('T', ' ', $posted_to_ts_str); if (strlen($posted_to_ts_str) == 16) $posted_to_ts_str .= ':00';
    $is_export_request = isset($_POST['export_request']) && $_POST['export_request'] == '1';
    $posted_ip_sa_raw = trim($_POST['ip_sa'] ?? ''); $posted_ip_da_raw = trim($_POST['ip_da'] ?? '');
    $posted_bidirectional = isset($_POST['bidirectional']);
    $posted_ip_nsa_raw = trim($_POST['ip_nsa'] ?? ''); $posted_port_sp_raw = trim($_POST['port_sp'] ?? ''); $posted_port_dp_raw = trim($_POST['port_dp'] ?? '');
    $posted_sa_ips = sanitize_ip_list($posted_ip_sa_raw); $posted_da_ips = sanitize_ip_list($posted_ip_da_raw); $posted_nsa_ips = sanitize_ip_list($posted_ip_nsa_raw);
    $posted_sp_port = sanitize_port($posted_port_sp_raw); $posted_dp_port = sanitize_port($posted_port_dp_raw);
    $posted_executed_query_id = sanitize_string($_POST['query_id'] ?? '');
    $posted_posted_columns = $_POST['columns'] ?? [];

    $current_form_data = [
        'from_ts' => $posted_from_ts_str, 'to_ts' => $posted_to_ts_str,
        'ip_sa_raw' => $posted_ip_sa_raw, 'ip_da_raw' => $posted_ip_da_raw,
        'bidirectional' => $posted_bidirectional, 'ip_nsa_raw' => $posted_ip_nsa_raw,
        'port_sp_raw' => $posted_port_sp_raw, 'port_dp_raw' => $posted_port_dp_raw,
        'posted_columns' => $posted_posted_columns,
    ];

    $form_valid = true;

    // Validate POST data
    if (empty($posted_executed_query_id)) { $error_message = "Internal error: Query ID missing."; log_event('QUERY_ATTEMPT', 'ERROR', $error_message); $form_valid = false; }
    elseif (!$filter_provided = (!empty($posted_sa_ips) || !empty($posted_da_ips) || !empty($posted_nsa_ips) || $posted_sp_port !== null || $posted_dp_port !== null)) { $error_message = t('form_filter_required_error'); log_event('QUERY_ATTEMPT', 'REJECTED', t('form_filter_required_log') . " (QueryID: $posted_executed_query_id)"); $form_valid = false; }
    elseif (empty($posted_posted_columns)) { $error_message = t('form_alert_no_field_selected'); log_event('QUERY_ATTEMPT', 'REJECTED', "No columns selected (QueryID: $posted_executed_query_id)"); $form_valid = false; }

    if ($form_valid) {
        // Handle Column Selection
        if (in_array('*', $posted_posted_columns)) { $selected_columns = array_keys(AVAILABLE_COLUMNS); $is_select_all_columns = true; }
        else { $selected_columns = array_intersect($posted_posted_columns, array_keys(AVAILABLE_COLUMNS)); if (empty($selected_columns)) { $selected_columns = DEFAULT_COLUMNS; $is_select_all_columns = (count($selected_columns) == count(AVAILABLE_COLUMNS)); } else { $is_select_all_columns = false; } }

        // Log filter summary
        $filter_summary = [];
        if (!empty($posted_sa_ips)) $filter_summary[] = 'SA_IPs=' . count($posted_sa_ips);
        if (!empty($posted_da_ips)) $filter_summary[] = 'DA_IPs=' . count($posted_da_ips);
        $filter_summary[] = 'Bidirectional=' . ($posted_bidirectional ? 'Yes' : 'No');
        if (!empty($posted_nsa_ips)) $filter_summary[] = 'NSA_IPs=' . count($posted_nsa_ips);
        if ($posted_sp_port !== null) $filter_summary[] = 'SP=' . $posted_sp_port;
        if ($posted_dp_port !== null) $filter_summary[] = 'DP=' . $posted_dp_port;
        $filter_summary[] = 'Cols=' . ($is_select_all_columns ? '*' : count($selected_columns));
        $filter_summary[] = 'ExportRequest=' . ($is_export_request ? 'Yes' : 'No');
        $log_filter_details = implode(', ', $filter_summary);

        if ($db_status_ok) {
             // Build SQL
            $columns_sql = $is_select_all_columns ? '*' : implode(', ', array_map(function($col) { return '`' . addslashes($col) . '`'; }, $selected_columns));
            $table_sql = '`' . CLICKHOUSE_DATABASE . '`.`' . CLICKHOUSE_TABLE . '`';
            $where_conditions = [];
            $where_conditions[] = "`ts` >= subtractMinutes(toDateTime('" . addslashes($posted_from_ts_str) . "'), 30)";
            $where_conditions[] = "`ts` <= '" . addslashes($posted_to_ts_str) . "'";
            $where_conditions[] = "`te` >= '" . addslashes($posted_from_ts_str) . "'";
             if ($posted_bidirectional) { // ... ip logic ...
                 if (!empty($posted_sa_ips) && empty($posted_da_ips)) { $ip_list_sql = implode("', '", array_map('addslashes', $posted_sa_ips)); $where_conditions[] = "(`sa` IN ('" . $ip_list_sql . "') OR `da` IN ('" . $ip_list_sql . "'))"; }
                 elseif (empty($posted_sa_ips) && !empty($posted_da_ips)) { $ip_list_sql = implode("', '", array_map('addslashes', $posted_da_ips)); $where_conditions[] = "(`sa` IN ('" . $ip_list_sql . "') OR `da` IN ('" . $ip_list_sql . "'))"; }
                 elseif (!empty($posted_sa_ips) && !empty($posted_da_ips)) { $sa_ip_list_sql = implode("', '", array_map('addslashes', $posted_sa_ips)); $da_ip_list_sql = implode("', '", array_map('addslashes', $posted_da_ips)); $where_conditions[] = "( (`sa` IN ('" . $sa_ip_list_sql . "') AND `da` IN ('" . $da_ip_list_sql . "')) OR (`sa` IN ('" . $da_ip_list_sql . "') AND `da` IN ('" . $sa_ip_list_sql . "')) )"; }
             } else { // ... ip logic ...
                 if (!empty($posted_sa_ips)) { $ip_list_sql = implode("', '", array_map('addslashes', $posted_sa_ips)); $where_conditions[] = "`sa` IN ('" . $ip_list_sql . "')"; }
                 if (!empty($posted_da_ips)) { $ip_list_sql = implode("', '", array_map('addslashes', $posted_da_ips)); $where_conditions[] = "`da` IN ('" . $ip_list_sql . "')"; }
             }
             if (!empty($posted_nsa_ips)) { $nsa_clauses = []; foreach ($posted_nsa_ips as $ip) { $nsa_clauses[] = "`nsa` = '" . addslashes($ip) . "'"; } $where_conditions[] = "(" . implode(' OR ', $nsa_clauses) . ")"; }
             if ($posted_sp_port !== null) { $where_conditions[] = "`sp` = " . intval($posted_sp_port); }
             if ($posted_dp_port !== null) { $where_conditions[] = "`dp` = " . intval($posted_dp_port); }
            $generated_sql_base = "SELECT " . $columns_sql . "\nFROM " . $table_sql . "\n";
            if (!empty($where_conditions)) { $generated_sql_base .= "WHERE " . implode("\n  AND ", $where_conditions) . "\n"; }
            $generated_sql_base .= "ORDER BY ts ASC";

            $query_success = false; $query_stats = null;

            if ($is_export_request) { // Handle Export Request
                $generated_sql_with_format = $generated_sql_base . "\nFORMAT CSVWithNames";
                log_event('EXPORT_CSV', 'ATTEMPT', "Re-querying for export. (QueryID: $posted_executed_query_id)");
                log_event('EXPORT_CSV', 'SQL', t('log_sql_query') . "\n" . $generated_sql_base);
                session_write_close();
                $csv_data = execute_clickhouse_query($generated_sql_with_format, false, $query_stats, $posted_executed_query_id . '_export');
                if (is_string($csv_data)) {
                    $export_count = max(0, substr_count($csv_data, "\n") -1); // Estimate count, handle empty result
                    $export_log_details = t('results_export_log_attempt', ['count' => $export_count]);
                    log_event('EXPORT_CSV', 'OK', t('results_export_log_ok', ['details' => $export_log_details]));
                    header('Content-Type: text/csv; charset=utf-8');
                    header('Content-Disposition: attachment; filename="netflow_export_'.date('Ymd_His').'.csv"');
                    header('Pragma: no-cache'); header('Expires: 0');
                    echo "\xEF\xBB\xBF";
                    $output=fopen('php://output','w');
                    if($output===false){ log_event('EXPORT_CSV', 'FAIL', t('results_export_php_error')); exit; }
                    $protocol_map_export = load_protocol_map(PROTOCOL_MAP_FILE);
                    $lines = explode("\n", $csv_data);
                    $headers = [];
                    if (isset($lines[0])) { $headers = str_getcsv($lines[0]); } // Get headers
                    $pr_index = array_search('pr', $headers); // Find 'pr' index

                    foreach($lines as $i=>$line){
                        if(trim($line)==='') continue;
                        $fields=str_getcsv($line);
                        if($i > 0 && $pr_index !== false && isset($fields[$pr_index])) { // Apply mapping if header exists and field exists
                            if ($protocol_map_export !== false && $fields[$pr_index] !== '') {
                                 $protocol_number = (string)$fields[$pr_index];
                                 if (isset($protocol_map_export[$protocol_number])) { $fields[$pr_index] = $protocol_number . '(' . $protocol_map_export[$protocol_number] . ')'; }
                             }
                        }
                        fputcsv($output,$fields,';');
                    }
                    fclose($output);
                    exit;
                } else {
                    $error_message = $csv_data['error'] ?? t('error_unexpected_response');
                    log_event('EXPORT_CSV', 'FAIL', t('query_exec_csv_fail', ['query_id' => $posted_executed_query_id . '_export', 'filters' => $log_filter_details, 'error' => $error_message]));
                    session_start(); $_SESSION['error_message'] = "Export failed: " . $error_message; $_SESSION['failed_post_data'] = $current_form_data; session_write_close();
                    header('Location: index.php'); exit;
                }
            } else { // Normal JSON Fetch
                $generated_sql_with_format = $generated_sql_base . "\nLIMIT " . DISPLAY_ROW_LIMIT . "\nFORMAT JSON";
                log_event('QUERY_EXEC', 'ATTEMPT', t('query_exec_json_attempt', ['query_id' => $posted_executed_query_id]));
                log_event('QUERY_EXEC', 'SQL', t('log_sql_query') . "\n" . $generated_sql_base . "\nLIMIT " . DISPLAY_ROW_LIMIT);
                session_write_close();
                $query_result = execute_clickhouse_query($generated_sql_with_format, true, $query_stats, $posted_executed_query_id);
                $end_time = microtime(true);
                session_start();

                if (is_array($query_result) && isset($query_result['error'])) { $error_message = $query_result['error']; log_event('QUERY_EXEC', 'FAIL', t('query_exec_json_fail', ['query_id' => $posted_executed_query_id, 'filters' => $log_filter_details, 'error' => $error_message])); }
                elseif (!is_array($query_result)) { $error_message = t('form_unexpected_data_type'); log_event('QUERY_EXEC', 'FAIL', t('query_exec_json_fail', ['query_id' => $posted_executed_query_id, 'filters' => $log_filter_details, 'error' => $error_message])); }
                else { // Success
                    $query_success = true;
                    $results_data = $query_result['data'] ?? []; $results_meta = $query_result['meta'] ?? [];
                    $rows_returned = $query_result['rows'] ?? ($query_result['rows_before_limit'] ?? count($results_data)); $db_time = isset($query_stats['elapsed']) ? number_format($query_stats['elapsed'], 3).'s' : t('na');
                    log_event('QUERY_EXEC', 'OK', t('query_exec_json_ok', ['query_id' => $posted_executed_query_id, 'filters' => $log_filter_details, 'count' => $rows_returned, 'db_time' => $db_time]));
                    $_SESSION['last_query_success'] = true; $_SESSION['last_query_stats'] = $query_stats; $_SESSION['last_query_php_elapsed'] = $end_time - $start_time; $_SESSION['last_executed_query_id'] = $posted_executed_query_id; $_SESSION['last_form_data'] = $current_form_data; $_SESSION['last_query_sql'] = $generated_sql_base;
                    if ($is_select_all_columns && !empty($results_meta)) { $_SESSION['last_query_results_meta'] = $results_meta; }
                    elseif (!$is_select_all_columns && !empty($results_meta)) { $_SESSION['last_query_results_meta'] = array_filter($results_meta, function($meta_col) use ($selected_columns) { return in_array($meta_col['name'], $selected_columns); }); usort($_SESSION['last_query_results_meta'], function ($a, $b) use ($selected_columns) { $pos_a = array_search($a['name'], $selected_columns); $pos_b = array_search($b['name'], $selected_columns); return $pos_a - $pos_b; }); }
                    else { $_SESSION['last_query_results_meta'] = array_map(function($col_name) { return ['name' => $col_name, 'type' => 'Unknown']; }, $selected_columns); }
                    $_SESSION['last_query_results_data'] = $results_data;
                }
            }

            if ($query_success && !$is_export_request) { // Redirect only on successful JSON display query
                session_write_close(); header('Location: index.php'); exit;
            }
            // Handle errors for non-export requests
            if (!$is_export_request && $error_message) {
                 $_SESSION['error_message'] = $error_message;
                 $_SESSION['failed_post_data'] = $current_form_data;
                 session_write_close(); header('Location: index.php'); exit; // Redirect on error for JSON too
            }
            // Fall through only if POST error occurred *before* query attempt (validation, DB conn)

        } else { // DB Connection Failed
            $error_message = t('query_db_conn_error_ui', ['error' => $db_status_error_message ?? 'Unknown connection error']);
            log_event('QUERY_ATTEMPT', 'ERROR', t('query_db_conn_error_log', ['error' => $db_status_error_message ?? 'Unknown connection error']) . " (QueryID: $posted_executed_query_id)");
            // Fall through to render error
        }
    } // End $form_valid check

    // If we are here after POST, it means an error occurred before query/redirect.
    $form_from_ts = $posted_from_ts_str; $form_to_ts = $posted_to_ts_str;
    $form_ip_sa_raw = $posted_ip_sa_raw; $form_ip_da_raw = $posted_ip_da_raw;
    $form_bidirectional = $posted_bidirectional; $form_ip_nsa_raw = $posted_ip_nsa_raw;
    $form_port_sp_raw = $posted_port_sp_raw; $form_port_dp_raw = $posted_port_dp_raw;
    $form_posted_columns = $posted_posted_columns;

} else { /* Normal GET request handled at the top */ }

// Read Log File
$log_lines_result = read_last_log_lines(LOG_FILE, LOG_MAX_LINES_DISPLAY);
if ($log_lines_result === false) { $log_read_error = t('log_read_error', ['error' => 'File access issue']); } else { $log_lines = $log_lines_result; }

// Load protocol map if we have results to display
if ($render_results !== null && $render_meta !== null) { $render_columns = array_column($render_meta, 'name'); if (in_array('pr', $render_columns)) { $protocol_map = load_protocol_map(PROTOCOL_MAP_FILE); } }

// Close session before rendering final HTML
session_write_close();

// Helper function to format query stats
function format_query_stats($stats, $php_elapsed) {
    $output = [];
    if (isset($stats['elapsed'])) $output[] = t('results_status_db_time') . ': ' . number_format($stats['elapsed'], 3) . 's';
    $output[] = t('results_status_php_time') . ': ' . number_format($php_elapsed, 3) . 's';
    if (isset($stats['rows_read'])) $output[] = t('results_status_rows_read') . ': ' . number_format($stats['rows_read']);
    if (isset($stats['bytes_read'])) $output[] = t('results_status_bytes_read') . ': ' . number_format($stats['bytes_read']);
    return implode(' | ', $output);
}
?>
<!DOCTYPE html>
<html lang="<?= t('lang_code') ?>">
<head>
    <meta charset="<?= t('charset') ?>">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title><?= t('app_name') ?></title>
    <link rel="stylesheet" href="style.css">
    <link rel="icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><text y='.9em' font-size='90'>🖧</text></svg>">
</head>
<body>
<!-- Header, DB Status, Error Display -->
<div class="header-container">
    <h1><?= t('form_header') ?></h1>
    <div id="db-status-indicator" class="db-status <?= $db_status_ok ? 'db-status-ok' : 'db-status-error' ?>" title="<?= $db_status_ok ? t('db_tooltip_ok') : t('db_tooltip_error_prefix') . htmlspecialchars($db_status_error_message ?? '') ?>">
        <?= $db_status_ok ? t('db_status_ok') : t('db_status_error') ?>
        <?php if(!$db_status_ok): ?> <button type="button" id="copy-db-error-btn" class="copy-error-button" title="<?= t('db_copy_error_btn') ?>"> <?= t('db_copy_error_btn') ?> </button> <span class="tooltiptext"><?= htmlspecialchars($db_status_error_message ?? '') ?></span> <?php endif; ?>
    </div>
</div>

<?php if($error_message): ?>
<div class="error-message"> <strong><?= t('error_prefix') ?></strong> <?= htmlspecialchars($error_message) ?> </div>
<?php endif; ?>

<form method="POST" action="index.php" id="query-form">
    <input type="hidden" name="query_id" id="form_query_id" value="">
    <input type="hidden" name="export_request" id="export_request_flag" value="0">

    <details class="options-details">
        <summary><?= t('form_options_header') ?></summary>
        <div class="options-content">
            <div class="option-group">
                <label><?= t('form_fields_label') ?></label>
                <div class="column-checkbox-group" id="column-selection">
                    <label class="all-columns-label"> <input type="checkbox" name="columns[]" value="*" id="column-all" <?= (in_array('*', $form_posted_columns)) ? 'checked' : '' ?>> <?= t('form_fields_all') ?> </label>
                    <?php foreach (AVAILABLE_COLUMNS as $col => $unusedValue): $translation_key = 'col_desc_' . $col; $translated_desc = t($translation_key); ?>
                        <label title="<?= htmlspecialchars($translated_desc) ?>"> <input type="checkbox" name="columns[]" class="specific-column" value="<?= htmlspecialchars($col) ?>" id="column-<?= htmlspecialchars($col) ?>" <?= (in_array($col, $form_posted_columns) && !in_array('*', $form_posted_columns)) ? 'checked' : '' ?> <?= (in_array('*', $form_posted_columns)) ? 'disabled' : '' ?>> <?= htmlspecialchars($col) ?> (<?= htmlspecialchars($translated_desc) ?>) </label>
                    <?php endforeach; ?>
                </div> <small><?= t('form_fields_hint') ?></small>
            </div>
        </div>
    </details>

    <div class="main-filters filter-grid">
        <div class="filter-group ip-filter-group span-2"> <div class="ip-input-row"> <div class="ip-input"> <label for="ip_sa"><?= t('form_ip_source_label') ?></label> <textarea name="ip_sa" id="ip_sa" rows="2" placeholder="<?= htmlspecialchars(t('form_ip_placeholder')) ?>"><?= htmlspecialchars($form_ip_sa_raw) ?></textarea> </div> <div class="ip-input"> <label for="ip_da"><?= t('form_ip_dest_label') ?></label> <textarea name="ip_da" id="ip_da" rows="2" placeholder="<?= htmlspecialchars(t('form_ip_placeholder')) ?>"><?= htmlspecialchars($form_ip_da_raw) ?></textarea> </div> </div> <div class="bidirectional-checkbox"> <label> <input type="checkbox" name="bidirectional" id="bidirectional" value="1" <?= $form_bidirectional ? 'checked' : '' ?>> <?= t('form_bidirectional_label') ?> </label> <small><?= t('form_bidirectional_hint') ?></small> </div> </div>
        <div class="filter-group"> <label for="ip_nsa"><?= t('form_ip_real_label') ?></label> <textarea name="ip_nsa" id="ip_nsa" rows="1" placeholder="<?= htmlspecialchars(t('form_ip_real_placeholder')) ?>"><?= htmlspecialchars($form_ip_nsa_raw) ?></textarea> <small><?= t('form_ip_real_hint') ?></small> <p class="nsa-hint"><?= t('form_nsa_hint') ?></p> </div>
        <div class="filter-group"> <label for="port_sp"><?= t('form_port_source_label') ?></label> <input type="number" name="port_sp" id="port_sp" min="0" max="65535" placeholder="<?= htmlspecialchars(t('form_port_source_placeholder')) ?>" value="<?= htmlspecialchars($form_port_sp_raw) ?>"> </div>
        <div class="filter-group"> <label for="port_dp"><?= t('form_port_dest_label') ?></label> <input type="number" name="port_dp" id="port_dp" min="0" max="65535" placeholder="<?= htmlspecialchars(t('form_port_dest_placeholder')) ?>" value="<?= htmlspecialchars($form_port_dp_raw) ?>"> </div>
        <div class="filter-group time-filters span-full-width"> <div> <label for="from_ts"><?= t('form_time_start_label') ?></label> <input type="datetime-local" name="from_ts" id="from_ts" value="<?=date('Y-m-d\TH:i:s',strtotime($form_from_ts))?>" required step="1"> </div> <div> <label for="to_ts"><?= t('form_time_end_label') ?></label> <input type="datetime-local" name="to_ts" id="to_ts" value="<?=date('Y-m-d\TH:i:s',strtotime($form_to_ts))?>" required step="1"> </div> </div>
    </div>

    <div class="actions">
        <button type="submit" id="get-data-btn" <?= !$db_status_ok ? 'disabled title="' . t('form_button_get_data_disabled_tooltip') . ': ' . htmlspecialchars($db_status_error_message ?? '') . '"' : '' ?>> <?= t('form_button_get_data') ?> </button>
        <button type="button" id="cancel-btn" style="display: none; background-color: #dc3545;"> <?= t('form_button_cancel') ?> </button>
        <?php $results_available_for_export = ($render_results !== null); ?>
        <?php if ($db_status_ok && $results_available_for_export): ?>
            <button type="button" id="export-csv-btn" class="button export-button"> <?= t('form_button_export_csv') ?> </button>
        <?php endif; ?>
    </div>
</form>

<?php // Query Status section ?>
<?php if($render_results !== null): ?>
    <div class="status">
        <h3><?= t('results_status_header') ?></h3>
        <p><strong><?= t('results_status_stats') ?></strong> <?=format_query_stats($render_query_stats, $render_php_elapsed)?></p>
        <?php $total_rows_estimate = $render_query_stats['rows_read'] ?? ($render_query_stats['rows_before_limit'] ?? ($render_results ? count($render_results) : 0)); $displayed_rows = $render_results ? count($render_results) : 0; ?>
        <p><strong><?= t('results_status_total_rows') ?></strong> <?=number_format($displayed_rows)?> <?php if($total_rows_estimate > $displayed_rows && $displayed_rows >= DISPLAY_ROW_LIMIT): ?> <?= htmlspecialchars(t('results_status_showing_limit', ['limit' => DISPLAY_ROW_LIMIT])) ?> (<?=t('results_status_rows_read')?>: <?=number_format($total_rows_estimate)?>) <?php endif; ?> </p>
        <?php if(!empty($render_query_sql)): $sql_to_show = $render_query_sql . "\nLIMIT " . DISPLAY_ROW_LIMIT; ?>
            <details> <summary><?= htmlspecialchars(t('results_status_generated_sql', ['count' => $displayed_rows])) ?></summary> <pre><code class="sql"><?=htmlspecialchars(trim($sql_to_show))?></code></pre> </details>
        <?php endif;?>
    </div>
<?php endif;?>

<?php // Results table section ?>
<?php if($render_results !== null):?>
    <div class="results">
        <h3><?= htmlspecialchars(t('results_header', ['limit' => DISPLAY_ROW_LIMIT])) ?></h3>
    <?php if(empty($render_results)):?>
        <p><?= t('results_none_found') ?></p>
    <?php else:?>
        <table>
            <thead> <tr> <?php foreach($render_meta as $column):?> <th><?=htmlspecialchars($column['name'])?></th> <?php endforeach;?> </tr> </thead>
            <tbody>
                <?php foreach($render_results as $row): ?>
                <tr>
                    <?php foreach($render_meta as $column): $col_name = $column['name'] ?? null; $cell_value = $col_name ? ($row[$col_name] ?? '') : ''; if ($col_name === 'pr' && $protocol_map !== false && $cell_value !== '') { $protocol_number = (string)$cell_value; if (isset($protocol_map[$protocol_number])) { $cell_value = $protocol_number . '(' . $protocol_map[$protocol_number] . ')'; } } ?>
                        <td><?= htmlspecialchars((string)$cell_value) ?></td>
                    <?php endforeach;?>
                </tr>
                <?php endforeach;?>
            </tbody>
        </table>
        <?php $total_rows_estimate = $render_query_stats['rows_read'] ?? ($render_query_stats['rows_before_limit'] ?? count($render_results)); $displayed_rows = count($render_results); ?>
        <?php if ($total_rows_estimate > $displayed_rows && $displayed_rows >= DISPLAY_ROW_LIMIT): ?> <p><i><?= t('results_more_available') ?></i></p> <?php endif; ?>
    <?php endif;?>
    </div>
<?php endif;?>

<div class="log-display">
    <h3><?= htmlspecialchars(t('log_header', ['limit' => LOG_MAX_LINES_DISPLAY])) ?></h3>
    <?php if($log_read_error): ?> <div class="error-message"><?= t('error_prefix') ?> <?=htmlspecialchars($log_read_error)?></div>
    <?php elseif(empty($log_lines)): ?> <p><?= t('log_file_empty') ?></p>
    <?php else: ?> <pre class="log-content"><code><?php foreach($log_lines as $line){echo htmlspecialchars(trim($line))."\n";}?></code></pre>
    <?php endif; ?>
</div>

<script>
    const queryForm = document.getElementById('query-form');
    const getDataButton = document.getElementById('get-data-btn');
    const cancelButton = document.getElementById('cancel-btn');
    const copyDbErrorButton = document.getElementById('copy-db-error-btn');
    const statusIndicator = document.getElementById('db-status-indicator');
    const columnSelectionDiv = document.getElementById('column-selection');
    const formQueryIdInput = document.getElementById('form_query_id');
    const exportCsvButton = document.getElementById('export-csv-btn');
    const exportFlagInput = document.getElementById('export_request_flag');
    const allColumnsCheckbox = document.getElementById('column-all');
    const specificColumnCheckboxes = columnSelectionDiv ? Array.from(columnSelectionDiv.querySelectorAll('.specific-column')) : [];

    let currentQueryId = <?= isset($render_executed_query_id) ? json_encode($render_executed_query_id) : 'null' ?>;
    if (currentQueryId && formQueryIdInput) { formQueryIdInput.value = currentQueryId; }

    function generateQueryId() { return `nfquery_${Date.now()}_${Math.random().toString(36).substring(2, 9)}`; }

    // --- START: Checkbox Logic ---
    function updateSpecificCheckboxesState() {
        if (!allColumnsCheckbox || !specificColumnCheckboxes.length) return; // Safety check

        const isAllChecked = allColumnsCheckbox.checked;
        specificColumnCheckboxes.forEach(cb => {
            cb.disabled = isAllChecked;
            if (isAllChecked) {
                cb.checked = false; // Uncheck specific ones if 'all' is checked
            }
        });
    }

    if (allColumnsCheckbox) {
        allColumnsCheckbox.addEventListener('change', function() {
            updateSpecificCheckboxesState();
        });
    }

    specificColumnCheckboxes.forEach(cb => {
        cb.addEventListener('change', function() {
            if (this.checked) {
                // If a specific checkbox is checked, uncheck 'all'
                if (allColumnsCheckbox) {
                    allColumnsCheckbox.checked = false;
                }
            } else {
                // If a specific checkbox is unchecked, check if any others are checked
                const anySpecificChecked = specificColumnCheckboxes.some(otherCb => otherCb.checked);
                // If no specific ones are checked, check 'all'
                if (!anySpecificChecked && allColumnsCheckbox) {
                    allColumnsCheckbox.checked = true;
                }
            }
            // Always update the disabled state after a change
            updateSpecificCheckboxesState();
        });
    });
    // --- END: Checkbox Logic ---


    if (queryForm && getDataButton && cancelButton && formQueryIdInput) {
        queryForm.addEventListener('submit', function(event) {
            let isExport = (exportFlagInput && exportFlagInput.value === '1');

            // Generate NEW Query ID only if it's a normal "Get Data" request
            if (!isExport) {
                 currentQueryId = generateQueryId();
                 formQueryIdInput.value = currentQueryId;
                 console.log('Generated Query ID for submission:', currentQueryId);
                 // Reset export flag just in case for normal submit
                 if (exportFlagInput) exportFlagInput.value = '0';
             } else {
                 // For export, use the existing ID from the hidden field
                 currentQueryId = formQueryIdInput.value; // Update JS state for potential immediate cancel? Unlikely needed.
                 console.log('Submitting for export with Query ID:', currentQueryId);
             }

             // Validation
             if (allColumnsCheckbox && specificColumnCheckboxes.length > 0) {
                 const anySpecificChecked = specificColumnCheckboxes.some(cb => cb.checked);
                 if (!allColumnsCheckbox.checked && !anySpecificChecked) {
                     alert('<?= htmlspecialchars(t('form_alert_no_field_selected'), ENT_QUOTES, 'UTF-8') ?>');
                     event.preventDefault();
                     if(exportFlagInput) exportFlagInput.value = '0';
                     return false;
                 }
             }
             const ipSa=document.getElementById('ip_sa').value.trim(); const ipDa=document.getElementById('ip_da').value.trim(); const ipNsa=document.getElementById('ip_nsa').value.trim(); const portSp=document.getElementById('port_sp').value.trim(); const portDp=document.getElementById('port_dp').value.trim();
             if (ipSa === '' && ipDa === '' && ipNsa === '' && portSp === '' && portDp === '') {
                 alert('<?= htmlspecialchars(t('form_alert_no_filter'), ENT_QUOTES, 'UTF-8') ?>');
                 event.preventDefault();
                 if(exportFlagInput) exportFlagInput.value = '0';
                 return false;
             }

            // Show loading state
            if (!isExport) { // Normal Submit
                getDataButton.disabled = true;
                getDataButton.textContent = '<?= htmlspecialchars(t('form_button_get_data_loading'), ENT_QUOTES, 'UTF-8') ?>';
                // Show Cancel button ONLY for normal submit AND if Query ID was set
                if (formQueryIdInput.value) {
                    cancelButton.style.display = 'inline-block';
                } else {
                    cancelButton.style.display = 'none'; // Hide if ID generation failed somehow
                }
            } else { // Export Submit
                if(exportCsvButton) { exportCsvButton.textContent = '<?= htmlspecialchars(t('form_button_get_data_loading'), ENT_QUOTES, 'UTF-8') ?>'; exportCsvButton.disabled = true; }
                cancelButton.style.display = 'none'; // Ensure cancel is hidden during export submit
            }
        });

        cancelButton.addEventListener('click', function() {
            const queryIdToCancel = formQueryIdInput.value; // *** Always read from hidden input ***
            if (!queryIdToCancel) { console.warn('Cancel button clicked, but no Query ID found in hidden field.'); cancelButton.style.display = 'none'; getDataButton.disabled = !statusIndicator || !statusIndicator.classList.contains('db-status-ok'); getDataButton.textContent = '<?= htmlspecialchars(t('form_button_get_data'), ENT_QUOTES, 'UTF-8') ?>'; return; }
            // --- UI Update ---
            cancelButton.style.display = 'none'; // Hide self
            getDataButton.disabled = !statusIndicator || !statusIndicator.classList.contains('db-status-ok'); // Re-enable Get Data
            getDataButton.textContent = '<?= htmlspecialchars(t('form_button_get_data'), ENT_QUOTES, 'UTF-8') ?>'; // Restore original text
            console.log(`Requesting cancellation for query ID: ${queryIdToCancel}`);
            // --- Send Request ---
            fetch(`index.php?action=cancel&query_id=${encodeURIComponent(queryIdToCancel)}`)
                .then(response => response.json())
                .then(data => { if (data.success) { console.log('<?= htmlspecialchars(t('js_cancel_request_sent'), ENT_QUOTES, 'UTF-8') ?>'.replace('%query_id%', queryIdToCancel)); } else { console.error('<?= htmlspecialchars(t('js_cancel_request_failed'), ENT_QUOTES, 'UTF-8') ?>'.replace('%query_id%', queryIdToCancel), data.message || 'Unknown error'); } })
                .catch(error => { console.error('<?= htmlspecialchars(t('js_cancel_request_failed'), ENT_QUOTES, 'UTF-8') ?>'.replace('%query_id%', queryIdToCancel), error); })
                .finally(() => {
                    // Clear hidden field *after* cancellation attempt
                    if (formQueryIdInput) formQueryIdInput.value = '';
                    currentQueryId = null; // Clear JS state variable too
                });
        });

        if (exportCsvButton && exportFlagInput) {
            exportCsvButton.addEventListener('click', function() {
                exportFlagInput.value = '1'; // Set flag
                // Ensure Query ID from the displayed results is in the hidden field
                const displayedQueryId = <?= isset($render_executed_query_id) ? json_encode($render_executed_query_id) : 'null' ?>;
                if (displayedQueryId && formQueryIdInput) {
                    formQueryIdInput.value = displayedQueryId;
                } else if (!formQueryIdInput.value) {
                    // This case should ideally not happen if export button is shown only when results are present
                    alert("Error: Cannot export without a valid query context.");
                    exportFlagInput.value = '0';
                    return;
                }

                console.log('Export button clicked, setting flag and submitting form.');
                 // Basic validation before submitting for export...
                 if (allColumnsCheckbox && specificColumnCheckboxes.length > 0) {
                     const anySpecificChecked = specificColumnCheckboxes.some(cb => cb.checked);
                     if (!allColumnsCheckbox.checked && !anySpecificChecked) {
                         alert('<?= htmlspecialchars(t('form_alert_no_field_selected'), ENT_QUOTES, 'UTF-8') ?>');
                         exportFlagInput.value = '0';
                         return;
                     }
                 }
                 const ipSa=document.getElementById('ip_sa').value.trim(); const ipDa=document.getElementById('ip_da').value.trim(); const ipNsa=document.getElementById('ip_nsa').value.trim(); const portSp=document.getElementById('port_sp').value.trim(); const portDp=document.getElementById('port_dp').value.trim();
                 if (ipSa === '' && ipDa === '' && ipNsa === '' && portSp === '' && portDp === '') {
                     alert('<?= htmlspecialchars(t('form_alert_no_filter'), ENT_QUOTES, 'UTF-8') ?>');
                     exportFlagInput.value = '0';
                     return;
                 }

                queryForm.submit();
                // Reset flag after a small delay, allowing submit to proceed
                setTimeout(() => { if(exportFlagInput) exportFlagInput.value = '0'; }, 200);
            });
        }
    }

    window.addEventListener('pageshow', function(event) {
        if (exportFlagInput) { exportFlagInput.value = '0'; } // Reset export flag
        if (exportCsvButton) { exportCsvButton.textContent = '<?= htmlspecialchars(t('form_button_export_csv'), ENT_QUOTES, 'UTF-8') ?>'; exportCsvButton.disabled = false; } // Reset export button

        if (getDataButton) {
             const dbOk = statusIndicator && statusIndicator.classList.contains('db-status-ok');
             getDataButton.disabled = !dbOk;
             getDataButton.textContent = '<?= htmlspecialchars(t('form_button_get_data'), ENT_QUOTES, 'UTF-8') ?>'; // Use new text
             if (!dbOk) { const baseTooltip = '<?= htmlspecialchars(t('form_button_get_data_disabled_tooltip'), ENT_QUOTES, 'UTF-8') ?>'; const errorMsgRaw = statusIndicator ? statusIndicator.getAttribute('title') : ''; const errorMsg = errorMsgRaw ? errorMsgRaw.replace('<?= htmlspecialchars(t('db_tooltip_error_prefix'), ENT_QUOTES, 'UTF-8') ?>', '').trim() : ''; getDataButton.title = baseTooltip + (errorMsg ? ': ' + errorMsg : ''); }
             else { getDataButton.title = ''; }
        }
        if (cancelButton) { cancelButton.style.display = 'none'; } // Always hide cancel on page load

        // Reset form only if using back/forward or no results were rendered from session
        const resultsWereRendered = <?= isset($render_executed_query_id) ? 'true' : 'false' ?>;
        if (event.persisted || !resultsWereRendered) {
             if (queryForm) {
                 queryForm.reset(); // Resets form elements to default values specified in HTML
                 if (formQueryIdInput) formQueryIdInput.value = '';
                 // Ensure default checkbox state ('*' checked) is restored after reset
                 if(allColumnsCheckbox) {
                     allColumnsCheckbox.checked = true; // Explicitly check 'all'
                 }
                 updateSpecificCheckboxesState(); // Apply disabled state based on 'all' being checked
             }
             currentQueryId = null;
        } else if (formQueryIdInput && resultsWereRendered) {
            // If results were rendered, ensure hidden input still has the correct ID
            const renderedId = <?= isset($render_executed_query_id) ? json_encode($render_executed_query_id) : 'null' ?>;
            formQueryIdInput.value = renderedId;
            currentQueryId = renderedId; // Sync JS state var too
             // Ensure checkbox state reflects the loaded form data
            updateSpecificCheckboxesState();
        } else {
             // Fallback: ensure checkbox state is updated on load even if not reset
             updateSpecificCheckboxesState();
        }
    });

    // Copy DB Error Button Logic
    if (copyDbErrorButton && statusIndicator && statusIndicator.classList.contains('db-status-error')) {
        const tooltip = statusIndicator.querySelector('.tooltiptext');
        copyDbErrorButton.addEventListener('click', function() {
            // Need to fetch translated strings for JS
            const errorPrefix = '<?= htmlspecialchars(t('db_tooltip_error_prefix'), ENT_QUOTES, 'UTF-8') ?>';
            const copyNoErr = '<?= htmlspecialchars(t('db_copy_no_error'), ENT_QUOTES, 'UTF-8') ?>';
            const copiedBtnText = '<?= htmlspecialchars(t('db_copied_btn'), ENT_QUOTES, 'UTF-8') ?>';
            const copyFailText = '<?= htmlspecialchars(t('db_copy_error_fail'), ENT_QUOTES, 'UTF-8') ?>';
            const tooltipOk = '<?= htmlspecialchars(t('db_tooltip_ok'), ENT_QUOTES, 'UTF-8') ?>';
            const originalButtonText = '<?= htmlspecialchars(t('db_copy_error_btn'), ENT_QUOTES, 'UTF-8') ?>';

            const errorMessage = tooltip ? tooltip.textContent : (statusIndicator.getAttribute('title') || copyNoErr);

            if (errorMessage && errorMessage !== tooltipOk) {
                navigator.clipboard.writeText(errorMessage.replace(errorPrefix, '').trim()).then(() => {
                    this.textContent = copiedBtnText;
                    this.disabled = true; // Visually confirm copy
                    setTimeout(() => {
                        this.textContent = originalButtonText;
                        this.disabled = false;
                    }, 1500);
                }).catch(err => {
                    console.error(copyFailText, err);
                    alert(copyFailText);
                });
            } else {
                console.warn(copyNoErr);
            }
        });
    }

    // Initial Checkbox State Update on page load
    document.addEventListener('DOMContentLoaded', function() {
        updateSpecificCheckboxesState();
    });

</script>

</body>
</html>