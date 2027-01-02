import { HttpClient } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { map } from 'rxjs/operators';

import { ConfigFormCreateRequestModel } from '~/app/ceph/cluster/configuration/configuration-form/configuration-form-create-request.model';

@Injectable({
  providedIn: 'root'
})
export class ConfigurationService {
  constructor(private http: HttpClient) {}

  private findValue(config: any, section: string) {
    if (!config.value) {
      return undefined;
    }
    return config.value.find((v: any) => v.section === section);
  }

  getValue(config: any, section: string) {
    let val = this.findValue(config, section);
    if (!val) {
      const indexOfDot = section.indexOf('.');
      if (indexOfDot !== -1) {
        val = this.findValue(config, section.substring(0, indexOfDot));
      }
    }
    if (!val) {
      val = this.findValue(config, 'global');
    }
    if (val) {
      return val.value;
    }
    return config.default;
  }

  getConfigData() {
    return this.http.get('api/cluster_conf/');
  }

  get(configOption: string) {
    return this.http.get(`api/cluster_conf/${configOption}`);
  }

  // The mon section takes precedence over global, which also applies to the mons.
  // Values that are only set in ceph.conf are not part of the config dump.
  getMonAllowPoolDelete(): Observable<boolean> {
    return this.get('mon_allow_pool_delete').pipe(
      map((data: { value?: Array<{ section: string; value: string }> }) => {
        const monSection = data?.value?.find((v) => v.section === 'mon');
        const globalSection = data?.value?.find((v) => v.section === 'global');
        return (monSection ?? globalSection)?.value === 'true';
      })
    );
  }

  filter(configOptionNames: Array<string>) {
    return this.http.get(`api/cluster_conf/filter?names=${configOptionNames.join(',')}`);
  }

  create(configOption: ConfigFormCreateRequestModel) {
    return this.http.post('api/cluster_conf/', configOption);
  }

  delete(configOption: string, section: string) {
    return this.http.delete(`api/cluster_conf/${configOption}?section=${section}`);
  }

  bulkCreate(configOptions: object) {
    return this.http.put('api/cluster_conf/', configOptions);
  }
}
