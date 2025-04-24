<?php
require_once 'config.php'; // Include config for DB details, functions, and translations

// --- Initialize variables ---
$partition_data = null;
$error_message = null;
$query_stats = null;
$start_time = microtime(true);
$db_table_name = CLICKHOUSE_DATABASE . '.' . CLICKHOUSE_TABLE;

// --- Define the SQL Query ---
// Combines original stats with disk size
$sql = sprintf(
    "SELECT
        partition,
        count() AS parts,
        sum(rows) AS rows,
        sum(bytes_on_disk) AS size_bytes,         -- Calculate total bytes
        formatReadableSize(size_bytes) AS size_readable -- Format bytes human-readable
    FROM system.parts
    WHERE (database = '%s') AND (`table` = '%s') AND active -- Keep active filter
    GROUP BY partition
    ORDER BY partition ASC
    FORMAT JSON", // Request JSON format
    addslashes(CLICKHOUSE_DATABASE),
    addslashes(CLICKHOUSE_TABLE)
);

// --- Execute the Query ---
log_event('PARTITION_QUERY', 'ATTEMPT', t('partitions_log_attempt'));
$result = execute_clickhouse_query($sql, true, $query_stats); // Request associative array

if (is_array($result) && isset($result['error'])) {
    // Handle query execution errors using translated string
    $error_message = t('partitions_fetch_error_query', ['error' => $result['error']]);
    log_event('PARTITION_QUERY', 'FAIL', t('partitions_log_fail', ['error' => $result['error']]));
} elseif (!is_array($result) || !isset($result['data'])) {
    // Handle unexpected response format using translated string
    $error_message = t('partitions_fetch_error_format');
    $raw_type = gettype($result);
    log_event('PARTITION_QUERY', 'ERROR', t('partitions_log_error', ['error' => $error_message, 'type' => $raw_type]));
} else {
    // Success
    $partition_data = $result['data'];
    $rows_fetched = count($partition_data);
    $db_time = isset($query_stats['elapsed']) ? number_format($query_stats['elapsed'], 3).'s' : t('na');
    log_event('PARTITION_QUERY', 'OK', t('partitions_log_ok', ['count' => $rows_fetched, 'db_time' => $db_time]));
}

$end_time = microtime(true);
$php_elapsed = $end_time - $start_time;

?>
<!DOCTYPE html>
<html lang="<?= t('lang_code') ?>">
<head>
    <meta charset="<?= t('charset') ?>">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title><?= t('partitions_title') ?></title>
    <link rel="stylesheet" href="style.css">
    <link rel="icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><text y='.9em' font-size='90'>🖧</text></svg>">
    <style>
        /* Add a little extra margin for this specific page's table */
        .partition-table { margin-top: 20px; }
        .status-info { margin: 15px 0; font-size: 0.9em; color: #555; }
        .back-link { margin-bottom: 20px; display: inline-block;}
        /* Ensure size column doesn't wrap unnecessarily */
        .partition-table th:last-child, .partition-table td:last-child { white-space: nowrap; }
    </style>
</head>
<body>

<div class="header-container">
    <h1><?= htmlspecialchars(t('partitions_header', ['db_table' => $db_table_name])) ?></h1>
</div>

<a href="index.php" class="button back-link"><?= t('back_to_main') ?></a>

<?php if ($error_message): ?>
    <div class="error-message">
        <strong><?= t('error_prefix') ?></strong> <?= htmlspecialchars($error_message) ?>
        <details style="margin-top:10px;">
            <summary><?= t('show_sql') ?></summary>
            <pre><code class="sql"><?= htmlspecialchars(explode("FORMAT", $sql)[0]) ?></code></pre>
        </details>
    </div>
<?php endif; ?>

<?php if ($partition_data !== null && !$error_message): ?>
    <div class="status-info">
        <?= htmlspecialchars(t('partitions_query_info', ['php_time' => number_format($php_elapsed, 3)])) ?>
        <?php if (isset($query_stats['elapsed'])): ?>
            <?= htmlspecialchars(t('partitions_query_info_db', ['db_time' => number_format($query_stats['elapsed'], 3)])) ?>
        <?php endif; ?>
         <?= htmlspecialchars(t('partitions_records_found', ['count' => count($partition_data)])) ?>
    </div>

    <?php if (empty($partition_data)): ?>
        <p><?= htmlspecialchars(t('partitions_no_data', ['db_table' => $db_table_name])) ?></p>
    <?php else: ?>
        <div class="results"> <!-- Reuse results container style -->
            <table class="partition-table">
                <thead>
                    <tr>
                        <th><?= t('partitions_col_partition') ?></th>
                        <th><?= t('partitions_col_parts') ?></th>
                        <th><?= t('partitions_col_rows') ?></th>
                        <th><?= t('partitions_col_size') ?></th>
                    </tr>
                </thead>
                <tbody>
                    <?php foreach ($partition_data as $row): ?>
                        <tr>
                            <td><?= htmlspecialchars($row['partition'] ?? t('na')) ?></td>
                            <td><?= isset($row['parts']) ? number_format($row['parts']) : t('na') ?></td>
                            <td><?= isset($row['rows']) ? number_format($row['rows']) : t('na') ?></td>
                            <td><?= htmlspecialchars($row['size_readable'] ?? t('na')) ?></td>
                        </tr>
                    <?php endforeach; ?>
                </tbody>
            </table>
        </div>
    <?php endif; ?>
<?php elseif (!$error_message): ?>
    <p><?= t('loading_data') ?></p> <?php // Should not happen unless error occurred before rendering ?>
<?php endif; ?>

</body>
</html>
