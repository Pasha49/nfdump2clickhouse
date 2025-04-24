<?php

// ClickHouse Connection Details
define('CLICKHOUSE_HOST', '127.0.0.1');
define('CLICKHOUSE_PORT', 8123);
define('CLICKHOUSE_USER', 'default');
define('CLICKHOUSE_PASSWORD', 'default');
define('CLICKHOUSE_DATABASE', 'nfdump');
define('CLICKHOUSE_TABLE', 'flows');

// --- Application Language ---
// Make sure a corresponding locale/xx.php file exists.
define('APP_LANG', 'en');

// --- Logging Configuration ---
define('LOG_FILE', '/var/log/netflow_ui/app.log');
define('LOG_MAX_LINES_DISPLAY', 50);

// --- Protocol Mapping ---
define('PROTOCOL_MAP_FILE', 'protocol-numbers-1.csv');

// --- Optional Configurations ---
define('CONNECTION_CHECK_TIMEOUT', 3);

// Default columns to display if none are selected
define('DEFAULT_COLUMNS', ['ts', 'te', 'sa', 'da', 'sp', 'dp', 'pr', 'nsa', 'ipkt', 'ibyt']);

// Available columns for selection
define('AVAILABLE_COLUMNS', [
    'ts' => '', 'te' => '', 'sa' => '', 'da' => '', 'sp' => '', 'dp' => '',
    'pr' => '', 'ipkt' => '', 'ibyt' => '', 'nsa' => '', 'in' => '', 'out' => '',
    'exid' => '', 'flowsrc' => ''
]);
define('DISPLAY_ROW_LIMIT', 10000);

// --- Logging Function ---
function log_event(string $eventType, string $status, string $message = ''): void
{
    $logDir = dirname(LOG_FILE);
    // Check if directory exists, if not try to create it
    if (!is_dir($logDir)) {
        if (!@mkdir($logDir, 0755, true) && !is_dir($logDir)) { // Check mkdir result and re-check is_dir
            error_log("Log Error: Cannot create log directory: " . $logDir);
            return;
        }
    } elseif (!is_writable($logDir)) { // Check if directory is writable
        error_log("Log Error: Log directory not writable: " . $logDir);
        return;
    }

    $timestamp = date('Y-m-d H:i:s');
    $clientIp = $_SERVER['REMOTE_ADDR'] ?? 'Unknown IP';
    $logMessage = sprintf(
        "[%s] [%s] [%-18s] [%-7s] %s\n",
        $timestamp,
        $clientIp,
        $eventType,
        $status,
        $message
    );
    // Append to log file with exclusive lock
    @file_put_contents(LOG_FILE, $logMessage, FILE_APPEND | LOCK_EX);
}

// --- Language Loading and Translation Function ---
$GLOBALS['translations'] = []; // Initialize translations array globally
$locale_file = __DIR__ . '/locale/' . APP_LANG . '.php';

if (file_exists($locale_file)) {
    $GLOBALS['translations'] = require $locale_file;
    log_event('LOCALE_LOAD', 'OK', 'Loaded language file: ' . basename($locale_file));
} else {
    $error_msg = 'Language file not found: ' . basename($locale_file) . '. Using defaults/keys.';
    log_event('LOCALE_LOAD', 'ERROR', $error_msg);

    // Try loading English as a fallback if the requested language wasn't English
    $fallback_locale_file = __DIR__ . '/locale/en.php';
    if (APP_LANG !== 'en' && file_exists($fallback_locale_file)) {
        $GLOBALS['translations'] = require $fallback_locale_file;
        log_event('LOCALE_LOAD', 'WARN', 'Falling back to English locale: ' . basename($fallback_locale_file));
    } else {
        // Critical: Even English is missing or was the requested one and failed
        error_log("CRITICAL: Default language file 'en.php' or requested '" . basename($locale_file) . "' not found.");
        // Optional: Display a basic error message if this happens early in execution?
        // echo "Critical Error: Language files missing."; exit;
    }
}

/**
 * Translates a given key using the loaded language file.
 * Replaces placeholders like %placeholder% with values from $params.
 *
 * @param string $key The key to translate.
 * @param array $params Associative array of placeholders => values.
 * @return string The translated string, or the key if not found.
 */
function t(string $key, array $params = []): string
{
    // Use the global translations array loaded earlier
    $translation = $GLOBALS['translations'][$key] ?? $key; // Return key itself if not found

    // Replace placeholders if params are provided
    if (!empty($params)) {
        foreach ($params as $placeholder => $value) {
            // Ensure value is scalar or can be cast to string before replacing
            if (is_scalar($value) || (is_object($value) && method_exists($value, '__toString'))) {
                $translation = str_replace('%' . $placeholder . '%', (string)$value, $translation);
            } else {
                // Log a warning for non-scalar values
                log_event('TRANSLATE_WARN', 'SKIP_PARAM', "Non-scalar value provided for placeholder %{$placeholder}% in key '{$key}'");
            }
        }
    }
    return $translation;
}
// --- End Language ---

// --- Helper Functions ---
function sanitize_string(string $input): string
{
    return htmlspecialchars(trim($input), ENT_QUOTES, 'UTF-8');
}

function sanitize_ip_list(string $input): array
{
    $items = preg_split('/[\s,]+/', $input); // Split by comma or whitespace
    $valid_ips = [];
    if (is_array($items)) {
        foreach ($items as $item) {
            $trimmed_ip = trim($item);
            // Check if not empty and is a valid IP address
            if (!empty($trimmed_ip) && filter_var($trimmed_ip, FILTER_VALIDATE_IP)) {
                $valid_ips[] = $trimmed_ip;
            }
        }
    }
    return $valid_ips;
}

function sanitize_port(?string $input): ?int
{
    if ($input === null || $input === '') {
        return null;
    }
    $trimmed = trim($input);
    if (ctype_digit($trimmed)) { // Check if string contains only digits
        $port = intval($trimmed);
        if ($port >= 0 && $port <= 65535) { // Check valid port range
            return $port;
        }
    }
    return null; // Return null if not a valid port number
}

/**
 * Reads the last N lines from a file efficiently.
 *
 * @param string $filepath Path to the file.
 * @param int $lines Number of lines to retrieve.
 * @return array|false Array of the last lines on success, false on failure.
 */
function read_last_log_lines(string $filepath, int $lines): array | false
{
    if (!file_exists($filepath) || !is_readable($filepath)) {
        log_event('LOG_READ', 'ERROR', "File not readable: " . $filepath);
        return false;
    }
    $f = @fopen($filepath, "rb");
    if ($f === false) {
        log_event('LOG_READ', 'ERROR', "Failed to open file: " . $filepath);
        return false;
    }

    // Estimate buffer size
    $avgLineLength = 200;
    $bufferSize = max(8192, $avgLineLength * ($lines + 10));

    $fileSize = @filesize($filepath);
    if ($fileSize === false || $fileSize === 0) {
        @fclose($f);
        return []; // Empty file
    }

    // Seek near the end
    $seekPos = max(0, $fileSize - $bufferSize);
    if (@fseek($f, $seekPos, SEEK_SET) !== 0 && $seekPos > 0) {
        @fseek($f, 0, SEEK_SET); // Fallback to start
        log_event('LOG_READ', 'WARN', "Failed to seek near end, reading from start for: " . $filepath);
    }

    // Read from seek position to end
    $output = '';
    while (!feof($f)) {
        $chunk = @fread($f, 8192);
        if ($chunk === false) {
            log_event('LOG_READ', 'ERROR', "Error reading file chunk: " . $filepath);
            @fclose($f);
            break;
        }
        if ($chunk === '') {
             if (feof($f)) break;
             log_event('LOG_READ', 'WARN', "Empty chunk read before EOF: " . $filepath);
             usleep(10000);
             continue;
        }
        $output .= $chunk;
    }
    @fclose($f);

    // Process lines
    $data = explode("\n", trim($output));
    $data = array_filter($data, function ($line) {
        return $line !== '';
    });
    $lastLines = array_slice($data, -$lines);

    return $lastLines;
}

// --- DB Functions ---
function check_clickhouse_connection(): array
{
    $ch_url = sprintf('http://%s:%d/', CLICKHOUSE_HOST, CLICKHOUSE_PORT);
    $ch = curl_init();
    curl_setopt($ch, CURLOPT_URL, $ch_url);
    curl_setopt($ch, CURLOPT_RETURNTRANSFER, true);
    curl_setopt($ch, CURLOPT_POST, 1);
    curl_setopt($ch, CURLOPT_POSTFIELDS, 'SELECT 1');
    curl_setopt($ch, CURLOPT_TIMEOUT, CONNECTION_CHECK_TIMEOUT);
    curl_setopt($ch, CURLOPT_CONNECTTIMEOUT, CONNECTION_CHECK_TIMEOUT);
    curl_setopt($ch, CURLOPT_FOLLOWLOCATION, false);
    curl_setopt($ch, CURLOPT_HTTPHEADER, [
        'X-ClickHouse-User: ' . CLICKHOUSE_USER,
        'X-ClickHouse-Key: ' . CLICKHOUSE_PASSWORD,
        'Content-Type: text/plain'
    ]);
    $response = curl_exec($ch);
    $http_code = curl_getinfo($ch, CURLINFO_HTTP_CODE);
    $curl_error_no = curl_errno($ch);
    $curl_error = curl_error($ch);
    curl_close($ch);

    $result = [];
    $error_key = '';
    $error_params = [];

    if ($curl_error_no !== 0) {
        $error_key = 'error_db_connect_curl';
        $error_params = ['errno' => $curl_error_no, 'error' => $curl_error];
    } elseif ($http_code === 200 && trim($response) === '1') {
        $result = ['status' => true, 'error' => null];
    } elseif ($http_code === 401 || $http_code === 403) {
        $error_key = 'error_db_connect_auth';
        $error_params = ['code' => $http_code];
    } else {
        $response_snippet = strlen($response) > 100 ? substr($response, 0, 100) . '...' : $response;
        $error_key = 'error_db_connect_http';
        $error_params = ['code' => $http_code, 'response' => htmlspecialchars(trim($response_snippet))];
    }

    if ($error_key) {
        $error_message = t($error_key, $error_params);
        $result = ['status' => false, 'error' => $error_message];
        log_event('DB_CONNECT_CHECK', 'ERROR', $error_message);
    } else {
        log_event('DB_CONNECT_CHECK', 'OK', t('log_db_connect_ok'));
    }
    return $result;
}

/**
 * Executes a query against ClickHouse.
 *
 * @param string $query The SQL query string.
 * @param bool $return_assoc Whether to return JSON results as an associative array.
 * @param ?array &$stats Reference to store query statistics summary. Passed by reference.
 * @param ?string $query_id Optional unique query ID to pass to ClickHouse.
 * @return array|string|false Array on JSON success, string on CSV/TSV success, array with 'error' key on failure.
 */
function execute_clickhouse_query(string $query, bool $return_assoc = true, ?array &$stats = null, ?string $query_id = null): array | string | false
{
    $base_url = sprintf('http://%s:%d/?database=%s', CLICKHOUSE_HOST, CLICKHOUSE_PORT, urlencode(CLICKHOUSE_DATABASE));
    $params = [];
    if ($query_id !== null) {
        $params['query_id'] = $query_id;
    }

    $is_json_format = str_ends_with(trim(strtoupper($query)), 'FORMAT JSON');
    if ($is_json_format) {
        $params['send_progress_in_http_headers'] = 1;
        $params['log_queries'] = 1;
    }

    $ch_url = $base_url;
    if (!empty($params)) {
        $ch_url .= '&' . http_build_query($params);
    }

    $ch = curl_init($ch_url);
    curl_setopt($ch, CURLOPT_POST, 1);
    curl_setopt($ch, CURLOPT_POSTFIELDS, $query);
    curl_setopt($ch, CURLOPT_RETURNTRANSFER, 1);
    curl_setopt($ch, CURLOPT_TIMEOUT, 300);
    curl_setopt($ch, CURLOPT_CONNECTTIMEOUT, 10);
    $headers_array = [
        'Content-Type: text/plain',
        'X-ClickHouse-User: ' . CLICKHOUSE_USER,
        'X-ClickHouse-Key: ' . CLICKHOUSE_PASSWORD
    ];
    $response_headers = [];

    if ($is_json_format) {
        curl_setopt($ch, CURLOPT_HEADERFUNCTION, function ($curl, $header) use (&$response_headers) {
            $len = strlen($header);
            $header_parts = explode(':', $header, 2);
            if (count($header_parts) < 2) {
                return $len;
            }
            $key = strtolower(trim($header_parts[0]));
            if (!isset($response_headers[$key])) {
                $response_headers[$key] = [];
            }
            $response_headers[$key][] = trim($header_parts[1]);
            return $len;
        });
    }
    curl_setopt($ch, CURLOPT_HTTPHEADER, $headers_array);

    $response = curl_exec($ch);
    $http_code = curl_getinfo($ch, CURLINFO_HTTP_CODE);
    $curl_error_no = curl_errno($ch);
    $curl_error = curl_error($ch);
    curl_close($ch);

    $error_key = '';
    $error_params = [];
    $response_for_error = '';

    if ($curl_error_no !== 0) {
        if (in_array($curl_error_no, [CURLE_OPERATION_TIMEDOUT])) { $error_key = 'error_query_timeout'; }
        elseif (in_array($curl_error_no, [CURLE_COULDNT_CONNECT, CURLE_COULDNT_RESOLVE_HOST])) { $error_key = 'error_query_connect'; }
        else { $error_key = 'error_query_curl'; $error_params = ['errno' => $curl_error_no]; }
        $response_for_error = $curl_error;
    } elseif ($http_code !== 200) {
        if (stripos($query, 'KILL QUERY') === 0 && $http_code !== 200) { $error_key = 'error_query_http_error_resp'; $error_params = ['code' => $http_code, 'response' => htmlspecialchars(trim($response))]; }
        elseif ($http_code === 504) { $error_key = 'error_query_gateway_timeout'; }
        elseif ($http_code === 401 || $http_code === 403) { $error_key = 'error_query_auth'; }
        else { $error_key = 'error_query_http_error_resp'; $error_params = ['code' => $http_code, 'response' => htmlspecialchars(trim($response))]; }
        if (empty($error_params) && $error_key !== '') { $error_key = 'error_query_http_error'; $error_params = ['code' => $http_code]; }
        $response_for_error = $response;
    }

    if ($error_key) {
        $error_message = t($error_key, $error_params);
        return ['error' => $error_message];
    }

    // Success path
    if ($is_json_format && isset($response_headers['x-clickhouse-summary'][0])) {
        $summary = json_decode($response_headers['x-clickhouse-summary'][0], true);
        if ($summary) {
            $stats = $summary;
        }
    }

    $trimmed_query_upper = trim(strtoupper($query));
    if (str_ends_with($trimmed_query_upper, 'FORMAT CSVWITHNAMES')) { return $response; }
    elseif ($is_json_format) {
        $decoded = json_decode($response, $return_assoc);
        if (json_last_error() !== JSON_ERROR_NONE) { return ['error' => t('error_json_decode', ['error' => json_last_error_msg()])]; }
        if (isset($decoded['statistics']) && $stats === null) { $stats = $decoded['statistics']; }
        return $decoded;
    } elseif (str_ends_with($trimmed_query_upper, 'FORMAT TABSEPARATED')) { return $response; }
    elseif (stripos($trimmed_query_upper, 'KILL QUERY') === 0) { return ['success' => true]; }

    // Fallback
    return ['error' => t('error_unexpected_response')];
}

// --- Protocol Mapping ---
function load_protocol_map(string $filepath): array | false
{
    if (!file_exists($filepath) || !is_readable($filepath)) {
        log_event('PROTOCOL_MAP', 'ERROR', "File not found or not readable: " . $filepath);
        return false;
    }
    $protocol_map = [];
    $handle = @fopen($filepath, "r");
    if ($handle === false) {
        log_event('PROTOCOL_MAP', 'ERROR', "Failed to open file: " . $filepath);
        return false;
    }
    $is_header = true;
    while (($data = fgetcsv($handle, 1000, ",")) !== false) {
        if ($is_header) {
            $is_header = false;
            continue;
        }
        if (isset($data[0]) && isset($data[1]) && trim($data[0]) !== '' && trim($data[1]) !== '') {
            $number = trim($data[0]);
            $keyword = trim($data[1]);
            if (ctype_digit($number)) {
                $protocol_map[$number] = $keyword;
            }
        }
    }
    fclose($handle);
    if (empty($protocol_map)) {
        log_event('PROTOCOL_MAP', 'WARN', "Protocol map loaded successfully but is empty or contains no valid entries: " . $filepath);
    } else {
        log_event('PROTOCOL_MAP', 'OK', "Successfully loaded " . count($protocol_map) . " protocols from " . $filepath);
    }
    return $protocol_map;
}

?>