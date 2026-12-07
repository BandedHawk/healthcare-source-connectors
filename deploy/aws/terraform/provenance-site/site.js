// The provenance site's host rule, as a CloudFront Function (cloudfront-js-2.0) on viewer requests and responses
// (docs/PROVENANCE-RUNBOOKS.md R1 step 6). It is scripts/provenance-site.py's host_key and choose(), which
// host-plan checks every build against before deploy/aws/provenance-site.sh uploads it; change them together.
//
// Under the base, a directory's file is its index.html; a definition's (StructureDefinition, CodeSystem, ValueSet)
// is <path>.json for a request asking for JSON (Accept naming application/fhir+json or application/json, or
// _format json, application/json or application/fhir+json) and <path>.html otherwise; any other path is its own
// file. Anything outside the base is 404. Every response says Vary: Accept, for caches in front (Cloudflare).
var BASE = '/fhir/sdh';
var NEGOTIATED = /^(CodeSystem|StructureDefinition|ValueSet)\/[A-Za-z0-9][A-Za-z0-9._-]*$/;
var JSON_TYPES = ['application/fhir+json', 'application/json'];

function wantsJson(request) {
  var format = request.querystring['_format'];
  if (format) {
    var value = format.multiValue ? format.multiValue[0].value : format.value;
    try {
      value = decodeURIComponent(value);  // a literal "+" stays one, as provenance-site.py keeps it
    } catch (e) {
      // left as sent
    }
    if (value === 'json' || JSON_TYPES.indexOf(value) >= 0) {
      return true;
    }
  }
  var accept = request.headers['accept'];
  if (!accept) {
    return false;
  }
  var types = accept.value.split(',');
  for (var i = 0; i < types.length; i++) {
    if (JSON_TYPES.indexOf(types[i].split(';')[0].trim()) >= 0) {
      return true;
    }
  }
  return false;
}

function handler(event) {
  if (event.context.eventType === 'viewer-response') {
    event.response.headers['vary'] = { value: 'Accept' };
    return event.response;
  }
  var request = event.request;
  var uri = request.uri;
  if (uri !== BASE && uri.indexOf(BASE + '/') !== 0) {
    return { statusCode: 404, statusDescription: 'Not Found' };
  }
  var path = uri === BASE ? '' : uri.substring(BASE.length + 1);
  var key;
  if (path === '' || path.charAt(path.length - 1) === '/') {
    key = path + 'index.html';
  } else if (NEGOTIATED.test(path)) {
    key = path + (wantsJson(request) ? '.json' : '.html');
  } else {
    key = path;
  }
  request.uri = BASE + '/' + key;
  request.querystring = {};
  return request;
}
