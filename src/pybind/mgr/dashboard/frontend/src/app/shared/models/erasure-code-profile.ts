export class ErasureCodeProfile {
  name: string;
  plugin: string;
  k?: number;
  m?: number;
  c?: number;
  l?: number;
  d?: number;
  packetsize?: number;
  w?: string | number;
  'jerasure-per-chunk-alignment'?: string | boolean;
  technique?: string;
  scalar_mds?: 'jerasure' | 'isa' | 'shec';
  'crush-root'?: string;
  'crush-locality'?: string;
  'crush-failure-domain'?: string;
  'crush-zone-failure-domain'?: string;
  'crush-num-failure-domains'?: number;
  'crush-osds-per-failure-domain'?: number;
  'crush-device-class'?: string;
  'directory'?: string;
}

export enum CrushFailureDomains {
  Osd = 'osd',
  Host = 'host'
}
