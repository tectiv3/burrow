//! The small blocking HTTP seam the usage sources share. Runs on a
//! `spawn_blocking` thread, never on the async runtime.

use std::time::Duration;

const MAX_BODY_BYTES: u64 = 2 * 1024 * 1024;

pub(super) struct Response {
    pub status: u16,
    pub retry_after: Option<String>,
    pub body: String,
}

pub(super) fn get(
    url: &str,
    headers: &[(&str, String)],
    timeout: Duration,
) -> Result<Response, String> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(timeout))
        // No redirects: none of these APIs redirect, and a bearer token must
        // never follow one to another origin.
        .max_redirects(0)
        .build()
        .into();
    let mut request = agent.get(url).header("Accept", "application/json");
    for (name, value) in headers {
        request = request.header(*name, value);
    }
    let mut response = request.call().map_err(|error| error.to_string())?;
    let status = response.status().as_u16();
    let retry_after = response
        .headers()
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let body = response
        .body_mut()
        .with_config()
        .limit(MAX_BODY_BYTES)
        .read_to_string()
        .map_err(|error| error.to_string())?;
    Ok(Response {
        status,
        retry_after,
        body,
    })
}
