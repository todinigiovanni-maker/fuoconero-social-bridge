<?php
/**
 * Plugin Name: Fuoconero Private Poetry Inbox
 * Description: Read-only authenticated transport for the private editorial review mailbox.
 * Version: 1.0.0
 */
defined('ABSPATH') || exit;
add_action('rest_api_init', static function () {
    register_rest_route('fns-poetry-inbox/v1', '/read', array(
        'methods' => 'POST',
        'permission_callback' => static function ($request) {
            $page = get_post(11008);
            $key = $request->get_header('x-fns-poetry-inbox-key');
            if (!$page || $page->post_type !== 'page' || $page->post_status !== 'private' ||
                $page->post_name !== 'fns-private-poetry-review-inbox-v1' ||
                !is_string($key) || !preg_match('/\A[a-f0-9]{64}\z/D', $key) ||
                !preg_match('/FNS_INBOX_V1:([a-f0-9]{64})\s/', $page->post_content, $match) ||
                !hash_equals($match[1], hash('sha256', $key))) {
                return new WP_Error('fns_inbox_denied', 'Not authorized.', array('status' => 403));
            }
            return true;
        },
        'callback' => static function ($request) {
            $page = get_post(11008);
            $key = $request->get_header('x-fns-poetry-inbox-key');
            if (!$page || $page->post_type !== 'page' || $page->post_status !== 'private' ||
                $page->post_name !== 'fns-private-poetry-review-inbox-v1' ||
                !preg_match('/FNS_INBOX_V1:([a-f0-9]{64})\s+(EMPTY|[A-Za-z0-9+\/=]{1,60000})\s*<\/pre>/', $page->post_content, $match) ||
                !hash_equals($match[1], hash('sha256', $key))) {
                return new WP_Error('fns_inbox_invalid', 'Inbox unavailable.', array('status' => 403));
            }
            $response = new WP_REST_Response(array('payload' => $match[2]), 200);
            $response->header('Cache-Control', 'private, no-store, max-age=0');
            $response->header('Vary', 'X-FNS-Poetry-Inbox-Key');
            return $response;
        },
    ));
});
