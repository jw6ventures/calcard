// Prints, one per line, the events.json URL a view's fetchEventsForRange asks
// for when its month and week views of January 1900 are laid out from Sunday:
// both grids begin on 31 December 1899, before the first date the server
// serves events for.
//
// Usage: node event_fetch_range.mjs <view template> <week start partial>
import fs from 'node:fs';
import vm from 'node:vm';
import assert from 'node:assert/strict';

const [templatePath, partialPath] = process.argv.slice(2);
const source = fs.readFileSync(templatePath, 'utf8');
const partial = fs.readFileSync(partialPath, 'utf8')
  .replace('{{define "week_start_js"}}', '').replace('{{end}}', '');
function extract(name) {
  const start = source.indexOf('function ' + name + '(');
  assert.ok(start >= 0, `missing ${name}`);
  let depth = 0, end = source.indexOf('{', start);
  for (; end < source.length; end++) {
    if (source[end] === '{') depth++;
    if (source[end] === '}' && --depth === 0) break;
  }
  return source.slice(start, end + 1);
}

const helpers = ['formatLocalDate', 'startOfDay', 'startOfWeek', 'addDays', 'visibleRange', 'fetchEventsForRange'];
const script = partial + '\n' + helpers.map(extract).join('\n') +
  '\nvar range = visibleRange();\nfetchEventsForRange(range.start, range.end);';
for (const [currentView, currentDate] of [['month', new Date(1900, 0, 15)], ['week', new Date(1900, 0, 1)]]) {
  const urls = [];
  const context = {
    Date, String, encodeURIComponent, console, WEEK_START: 0, calendarID: 1,
    currentView, currentDate, currentListMonth: currentDate,
    fetch(url) { urls.push(url); return new Promise(() => {}); },
  };
  vm.runInNewContext(script, context);
  assert.equal(urls.length, 1, `${currentView}: one fetch`);
  console.log(urls[0]);
}
