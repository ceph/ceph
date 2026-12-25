export interface Lifecycle {
  LifecycleConfiguration: LifecycleConfiguration;
}

interface LifecycleConfiguration {
  Rule: Rule[];
}

export interface Rule {
  ID: string;
  Status: string;
  Transition: Transition;
  Prefix?: string;
  Filter?: Filter;
}

interface Filter {
  And?: And;
  Prefix?: string;
  Tag?: Tag | Tag[];
}

interface And {
  Prefix: string;
  Tag: Tag | Tag[];
}

export interface Tag {
  Key: string;
  Value: string;
}

interface Transition {
  Days: string;
  StorageClass: string;
}
