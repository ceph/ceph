local g = import 'grafonnet/grafana.libsonnet';

(import 'utils.libsonnet') {
  'rgw-gap-list.json':
    local matchers = $.matchers().matchers;
    local selected = '{%sbucket=~"$bucket",kind=~"$kind"}' % matchers;
    local clusterOnly = '{%s}' % matchers;
    local gapSeries(title, description, expr, x, y, w, h) =
      $.timeSeriesPanel(
        title=title,
        description=description,
        datasource='$datasource',
        gridPosition={ h: h, w: w, x: x, y: y },
        fillOpacity=10,
        lineWidth=1,
        drawStyle='line',
        showPoints='never',
        spanNulls=false,
        min=0,
        unit='short',
        decimals=0,
      ).addTargets([
        $.addTargetSchema(
          expr=expr,
          datasource='$datasource',
          legendFormat='{{bucket}} {{kind}}',
          instant=false,
          range=true,
        ),
      ]);
    local gapStat(title, description, expr, unit, legend, x, y, w, h, thresholds) =
      $.addStatPanel(
        title=title,
        description=description,
        unit=unit,
        datasource='$datasource',
        gridPosition={ x: x, y: y, w: w, h: h },
        colorMode='background',
        graphMode='none',
        justifyMode='auto',
        orientation='auto',
        textMode='auto',
        decimals=0,
        thresholdsMode='absolute',
        noValue='n/a',
      ).addThresholds(thresholds).addTarget(
        $.addTargetSchema(
          expr=expr,
          datasource='$datasource',
          instant=true,
          legendFormat=legend,
          range=false,
        )
      );

    $.dashboardSchema(
      'Ceph Object - Gap List',
      'Missing RADOS objects recorded by rgw-gap-list. A point changes when a scan finishes and the result is pushed.',
      'rgw-gap-list',
      'now-7d',
      '30s',
      16,
      $._config.dashboardTags + ['overview'],
      ''
    )
    .addAnnotation(
      $.addAnnotationSchema(
        1,
        '-- Grafana --',
        true,
        true,
        'rgba(0, 211, 255, 1)',
        'Annotations & Alerts',
        'dashboard'
      )
    )
    .addLinks([
      $.addLinkSchema(
        asDropdown=true,
        icon='external link',
        includeVars=true,
        keepTime=true,
        tags=[],
        targetBlank=false,
        title='Browse Dashboards',
        tooltip='',
        type='dashboards',
        url=''
      ),
    ])
    .addRequired(
      type='grafana', id='grafana', name='Grafana', version='5.0.0'
    )
    .addTemplate(
      g.template.datasource('datasource', 'prometheus', 'default', label='Data Source')
    )
    .addTemplate(
      $.addClusterTemplate()
    )
    .addTemplate(
      $.addTemplateSchema(
        'bucket',
        '$datasource',
        'label_values(rgw_gap_rados_objects_missing, bucket)',
        2,
        true,
        1,
        'Bucket',
        '',
        multi=false,
        allValues='.*',
        current={ selected: true, text: 'All', value: '$__all' },
      )
    )
    .addTemplate(
      $.addTemplateSchema(
        'kind',
        '$datasource',
        'label_values(rgw_gap_rados_objects_missing{bucket=~"$bucket"}, kind)',
        2,
        true,
        1,
        'Kind',
        '',
        multi=false,
        allValues='.*',
        current={ selected: true, text: 'All', value: '$__all' },
      )
    )
    .addPanels([
      gapStat(
        'Missing RADOS objects',
        'RADOS objects named by a bucket index entry and absent from the data pools.',
        'sum(rgw_gap_rados_objects_missing' + selected + ')',
        'short',
        'missing',
        0,
        0,
        6,
        4,
        [
          { color: 'green', value: null },
          { color: 'red', value: 1 },
        ]
      ),
      gapStat(
        'S3 objects with a gap',
        'Distinct S3 keys that have at least one missing RADOS object.',
        'sum(rgw_gap_s3_objects_affected' + selected + ')',
        'short',
        'affected',
        6,
        0,
        6,
        4,
        [
          { color: 'green', value: null },
          { color: 'red', value: 1 },
        ]
      ),
      gapStat(
        'Buckets by scan state',
        'completed is within 7 days, stale is older, running_or_dead has no end time.',
        'sum by (state) (rgw_gap_scan_buckets' + clusterOnly + ')',
        'short',
        '{{state}}',
        12,
        0,
        6,
        4,
        [
          { color: 'green', value: null },
        ]
      ),
      gapStat(
        'Active scanners',
        'Hosts currently running a scan.',
        'rgw_gap_scan_active_hosts' + clusterOnly,
        'short',
        'hosts',
        18,
        0,
        6,
        4,
        [
          { color: 'green', value: null },
        ]
      ),
      gapStat(
        'Last completed scan',
        'Newest bucket scan end time.',
        '(rgw_gap_scan_last_completed_seconds' + clusterOnly + ' > 0) * 1000',
        'dateTimeFromNow',
        'last completed',
        0,
        4,
        12,
        4,
        [
          { color: 'green', value: null },
        ]
      ),
      gapStat(
        'Results updated',
        'Newest gap record written by a scan.',
        '(rgw_gap_results_mtime_seconds' + clusterOnly + ' > 0) * 1000',
        'dateTimeFromNow',
        'updated',
        12,
        4,
        12,
        4,
        [
          { color: 'green', value: null },
        ]
      ),
      gapSeries(
        'Missing RADOS objects by bucket',
        'One series per bucket and kind. kind is head, multipart_tail, or other.',
        'rgw_gap_rados_objects_missing' + selected,
        0,
        8,
        12,
        9
      ),
      gapSeries(
        'S3 objects with a gap by bucket',
        'Distinct S3 keys with a missing head or tail object.',
        'rgw_gap_s3_objects_affected' + selected,
        12,
        8,
        12,
        9
      ),
    ]),
}
