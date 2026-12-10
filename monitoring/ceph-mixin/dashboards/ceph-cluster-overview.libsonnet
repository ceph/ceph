local g = import 'grafonnet/grafana.libsonnet';

(import 'utils.libsonnet') {
  'ceph-cluster.json':
    // Every query filters on the cluster label. The empty alternative keeps
    // matching a single cluster whose metrics carry no cluster label.
    local m = "cluster=~'$cluster|'";

    local target(expr,
                 legendFormat='',
                 refId=null,
                 instant=null,
                 interval=null,
                 step=null) =
      $.addTargetSchema(expr,
                        legendFormat,
                        instant=instant,
                        interval=interval,
                        step=step) + {
        [if refId != null then 'refId']: refId,
      };

    local graphPanel(title,
                     unit,
                     labelY1,
                     x,
                     y,
                     w,
                     h,
                     min=null,
                     fill=0,
                     legendShow=true,
                     showY2=true,
                     pointradius=5,
                     seriesOverrides=[],
                     targets=[]) =
      $.graphPanelSchema({},
                         title,
                         null,
                         'null',
                         false,
                         unit,
                         'short',
                         labelY1,
                         null,
                         min,
                         fill,
                         '$datasource') + {
        // The refIds are given in order unless a target sets its own.
        targets: std.mapWithIndex(
          function(i, t) { refId: std.char(std.codepoint('A') + i) } + t, targets
        ),
        type: 'timeseries',
        fieldConfig: { defaults: { custom: { fillOpacity: 8, showPoints: 'never' }, unit: unit } },
        gridPos: { x: x, y: y, w: w, h: h },
        legend+: { show: legendShow },
        pointradius: pointradius,
        seriesOverrides: seriesOverrides,
        // The minimum only applies to the left axis.
        yaxes: [super.yaxes[0], super.yaxes[1] { min: null, show: showY2 }],
      };

    // Panel in the format of Grafana's legacy heatmap panel.
    local heatmapPanel(title,
                       cardColor,
                       yAxisFormat,
                       x,
                       y,
                       target,
                       yAxisDecimals=null) =
      g.heatmapPanel.new(title=title,
                         datasource='$datasource',
                         cards_cardRound=1,
                         color_cardColor=cardColor,
                         color_colorScheme='interpolateBlues',
                         legend_show=true,
                         yAxis_decimals=yAxisDecimals,
                         yAxis_format=yAxisFormat)
      .addTarget(target) + {
        gridPos: { x: x, y: y, w: 6, h: 9 },
        links: [],
        xBucketSize: '',
      };

    // Stat panel that shows one value per target, e.g. the number of OSDs
    // that are in, out, up and down.
    local statusPanel(title, x, cornerRadius, crit, targets) = {
      colorMode: 'Panel',
      colors: {
        crit: crit,
        disable: 'rgba(128, 128, 128, 0.9)',
        ok: 'rgba(50, 128, 45, 0.9)',
        warn: 'rgba(237, 129, 40, 0.9)',
      },
      cornerRadius: cornerRadius,
      datasource: '$datasource',
      displayName: '',
      flipCard: false,
      flipTime: 5,
      fontFormat: 'Regular',
      gridPos: { x: x, y: 0, w: 6, h: 3 },
      isAutoScrollOnOverflow: false,
      isGrayOnNoData: false,
      isHideAlertsOnDisable: false,
      isIgnoreOKColors: false,
      links: [],
      options: {
        colorMode: 'background',
        graphMode: 'none',
        justifyMode: 'auto',
        orientation: 'auto',
        reduceOptions: { calcs: ['lastNotNull'], fields: '', values: false },
      },
      targets: targets,
      title: title,
      type: 'stat',
    };

    local statusTarget(alias,
                       expr,
                       refId,
                       valueHandler='Number Threshold',
                       displayAliasType='Always',
                       displayType='Regular',
                       displayValueWithAlias='When Alias Displayed',
                       instant=null,
                       interval=null,
                       warn=null,
                       crit=null) =
      $.addTargetSchema(expr,
                        alias,
                        instant=instant,
                        interval=interval,
                        aggregation='Last',
                        alias=alias,
                        decimals=2,
                        displayAliasType=displayAliasType,
                        displayType=displayType,
                        displayValueWithAlias=displayValueWithAlias,
                        units='none',
                        valueHandler=valueHandler,
                        warn=warn,
                        crit=crit) + { refId: refId };

    local percentageSteps = {
      mode: 'percentage',
      steps: [
        { color: 'green', value: null },
        { color: 'orange', value: 0.1 },
        { color: 'red', value: 10 },
      ],
    };

    $.dashboardSchema(
      'Ceph Cluster - Overview',
      'Ceph cluster overview',
      'edtb0oxdq',
      'now-6h',
      '30s',
      16,
      ['ceph', 'cluster'],
      ''
    ).addRequired(
      type='grafana', id='grafana', name='Grafana', version='5.0.0'
    ).addRequired(
      type='panel', id='graph', name='Graph', version='5.0.0'
    ).addRequired(
      type='panel', id='heatmap', name='Heatmap', version='5.0.0'
    ).addRequired(
      type='panel', id='singlestat', name='Singlestat', version='5.0.0'
    ).addLinks([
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
    ]).addTemplate({
      hide: 0,
      label: null,
      name: 'datasource',
      options: [],
      query: 'prometheus',
      refresh: 1,
      regex: '',
      type: 'datasource',
    }).addTemplate({
      datasource: { type: 'prometheus', uid: '${datasource}' },
      definition: 'label_values(ceph_health_status, cluster)',
      hide: 0,
      includeAll: false,
      label: 'Cluster',
      multi: false,
      name: 'cluster',
      options: [],
      query: {
        query: 'label_values(ceph_health_status, cluster)',
        refId: 'StandardVariableQuery',
      },
      refresh: 1,
      regex: '',
      skipUrlSync: false,
      sort: 0,
      type: 'query',
    }).addTemplate(
      $.addCustomTemplate(
        name='interval',
        query='1m,10m,30m,1h,6h,12h,1d,7d,14d,30d',
        refresh=2,
        label='Interval',
        auto_count=300,
        auto_min='1m',
        options=[
          { selected: true, text: 'auto', value: '$__auto_interval_interval' },
        ] + [
          { selected: false, text: i, value: i }
          for i in ['1m', '10m', '30m', '1h', '6h', '12h', '1d', '7d', '14d', '30d']
        ],
        auto=true,
      ) + {
        current: { text: 'auto', value: '$__auto_interval_interval' },
        datasource: null,
        includeAll: false,
        multi: false,
      }
    ).addPanels([
      $.addSingleStatSchema(
        ['rgba(50, 128, 45, 0.9)', 'rgba(237, 129, 40, 0.9)', 'rgb(255, 0, 0)'],
        '$datasource',
        'none',
        'Health Status',
        null,
        'current',
        false,
        100,
        false,
        false,
        '1,2'
      ).addTarget(
        target('ceph_health_status{%s}' % m, instant=true, interval='$interval', step=60)
      ) + {
        colorBackground: true,
        editable: false,
        'error': false,
        gridPos: { x: 0, y: 0, w: 6, h: 3 },
        hideTimeOverride: true,
        interval: '1m',
        span: 2,
        timeFrom: null,
        transparent: false,
        valueFontSize: '50%',
        valueMaps: [
          { op: '=', text: 'OK', value: '0' },
          { op: '=', text: 'WARN', value: '1' },
          { op: '=', text: 'ERR', value: '2' },
        ],
      },

      statusPanel('OSDs', 6, 0, 'rgb(255, 0, 0)', [
        statusTarget('All', 'count(ceph_osd_metadata{%s})' % m, 'A'),
        statusTarget('In', 'sum(ceph_osd_in{%s})' % m, 'B'),
        statusTarget('Out',
                     'sum(ceph_osd_in{%s} == bool 0)' % m,
                     'C',
                     displayAliasType='Warning / Critical',
                     interval='',
                     warn=1),
        statusTarget('Up', 'sum(ceph_osd_up{%s})' % m, 'D'),
        statusTarget('Down',
                     'sum(ceph_osd_up{%s} == bool 0)' % m,
                     'E',
                     displayAliasType='Warning / Critical',
                     warn=1,
                     crit=2),
      ]) + {
        fieldConfig: {
          defaults: {
            mappings: [],
            thresholds: { mode: 'percentage', steps: [{ color: 'green', value: null }] },
          },
          overrides: [
            {
              matcher: { id: 'byName', options: 'All' },
              properties: [{ id: 'color', value: { mode: 'fixed' } }],
            },
            {
              matcher: { id: 'byName', options: 'Out' },
              properties: [{ id: 'thresholds', value: percentageSteps }],
            },
            {
              matcher: { id: 'byName', options: 'Down' },
              properties: [{ id: 'thresholds', value: percentageSteps }],
            },
          ],
        },
      },

      statusPanel('Monitors', 12, 1, 'rgba(245, 54, 54, 0.9)', [
        statusTarget('In Quorum',
                     'sum(ceph_mon_quorum_status{%s})' % m,
                     'A',
                     valueHandler='Text Only',
                     interval=''),
        statusTarget('Total',
                     'count(ceph_mon_quorum_status{%s})' % m,
                     'B',
                     valueHandler='Text Only',
                     warn=2,
                     crit=1),
        statusTarget('MONs out of Quorum',
                     'count(ceph_mon_quorum_status{%s}) - sum(ceph_mon_quorum_status{%s})' % [m, m],
                     'C',
                     displayAliasType='Warning / Critical',
                     displayType='Annotation',
                     displayValueWithAlias='Never',
                     warn=1.1,
                     crit=1.6),
      ]) + { clusterName: '' },

      statusPanel('MGRs', 18, 1, 'rgba(245, 54, 54, 0.9)', [
        statusTarget('Active',
                     'count(ceph_mgr_status{%s} == 1) or vector(0)' % m,
                     'A',
                     instant=true),
        statusTarget('Standby',
                     'count(ceph_mgr_status{%s} == 0) or vector(0)' % m,
                     'B',
                     instant=true),
      ]),

      $.addSingleStatSchema(
        ['#299c46', 'rgba(237, 129, 40, 0.89)', '#d44a3a'],
        '$datasource',
        'percentunit',
        'Capacity used',
        null,
        'current',
        false,
        1,
        true,
        true,
        '0.7,0.8'
      ).addTarget(
        target('sum(ceph_osd_stat_bytes_used{%s})/sum(ceph_osd_stat_bytes{%s})' % [m, m],
               'Used')
      ) + {
        decimals: 2,
        gridPos: { x: 0, y: 6, w: 6, h: 6 },
      },

      graphPanel('PG States', 'short', null, 6, 6, 9, 6, min='0', showY2=false, seriesOverrides=[
        { alias: 'Active', color: '#508642', fill: 1, stack: 'A' },
        { alias: 'Total', color: '#f9e2d2' },
        { alias: 'Degraded', color: '#eab839' },
        { alias: 'Undersized', color: '#f9934e' },
        { alias: 'Inconsistent', color: '#e24d42' },
        { alias: 'Down', color: '#bf1b00' },
        { alias: 'Inactive', color: '#bf1b00', fill: 4, linewidth: 0, stack: 'A' },
      ], targets=[
        target('sum(ceph_pg_total{%s})' % m, 'Total', 'A'),
        target('sum(ceph_pg_active{%s})' % m, 'Active', 'B'),
        target('sum(ceph_pg_total{%s} - ceph_pg_active{%s})' % [m, m], 'Inactive', 'G'),
        target('sum(ceph_pg_undersized{%s})' % m, 'Undersized', 'F'),
        target('sum(ceph_pg_degraded{%s})' % m, 'Degraded', 'C'),
        target('sum(ceph_pg_inconsistent{%s})' % m, 'Inconsistent', 'D'),
        target('sum(ceph_pg_down{%s})' % m, 'Down', 'E'),
      ]),

      graphPanel('OSD Latencies', 'ms', null, 15, 6, 9, 6, legendShow=false, seriesOverrides=[
        { alias: 'Avg Apply Latency', color: '#7eb26d' },
      ], targets=[
        target('quantile(0.95, ceph_osd_apply_latency_ms{%s})' % m, 'Apply Latency P_95'),
        target('quantile(0.95, ceph_osd_commit_latency_ms{%s})' % m, 'Commit Latency P_95'),
        target('avg(ceph_osd_apply_latency_ms{%s})' % m, 'Avg Apply Latency'),
        target('avg(ceph_osd_commit_latency_ms{%s})' % m, 'Avg Commit Latency'),
      ]),

      graphPanel('Cluster I/O',
                 'Bps',
                 'Read (-) / Write (+)',
                 0,
                 9,
                 12,
                 9,
                 fill=1,
                 showY2=false,
                 pointradius=0.5,
                 seriesOverrides=[
                   { alias: 'Reads', transform: 'negative-Y' },
                 ],
                 targets=[
                   target('sum(rate(ceph_osd_op_w_in_bytes{%s}[$__rate_interval]))' % m, 'Writes'),
                   target('sum(rate(ceph_osd_op_r_out_bytes{%s}[$__rate_interval]))' % m, 'Reads'),
                 ]),

      graphPanel('In-/Egress',
                 'Bps',
                 ' Egress (-) / Ingress (+)',
                 12,
                 9,
                 12,
                 9,
                 fill=1,
                 legendShow=false,
                 showY2=false,
                 targets=[
                   target('sum(deriv(ceph_pool_stored{%s}[$__rate_interval]))' % m),
                 ]),

      heatmapPanel(
        'OSD Capacity Utilization',
        'rgb(0, 254, 255)',
        'percentunit',
        0,
        15,
        target('ceph_osd_stat_bytes_used{%s} / ceph_osd_stat_bytes{%s}' % [m, m],
               'Util (%)',
               interval='1m',
               step=60),
        yAxisDecimals=2,
      ) + {
        color+: { min: null },
        span: 12,
        timeFrom: null,
      },

      heatmapPanel('PGs per OSD',
                   '#b4ff00',
                   'none',
                   6,
                   15,
                   target('ceph_osd_numpg{%s}' % m, '#PGs')),

      graphPanel('Recovery Rate',
                 'ops',
                 'Recovery Ops/s',
                 12,
                 15,
                 12,
                 9,
                 legendShow=false,
                 targets=[
                   target('sum(rate(ceph_osd_recovery_ops{%s}[$__rate_interval]))' % m, 'Op/s'),
                 ]),
    ]),
}
