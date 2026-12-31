import { describe, expect, it } from 'vitest';
import { DEFAULT_ABR_DOWNSHIFT_FIT, DEFAULT_PLAYER_CONFIG, validateConfig, type MoqtPlayerConfig } from './config.js';

const config = (extra: object): MoqtPlayerConfig =>
  ({ url: 'https://example.com', namespace: 'live', createTransport: () => { throw new Error('unused'); }, ...extra }) as unknown as MoqtPlayerConfig;
const fit = (extra: object) => config({ abrDownshiftFit: { ...DEFAULT_ABR_DOWNSHIFT_FIT, ...extra } });

describe('experimental quality options', () => {
  it('are off by default', () => {
    expect(DEFAULT_PLAYER_CONFIG).toMatchObject({ abrUpshiftProbe: false, abrDownshiftFit: false, switchHoleSeek: false });
  });
  it.each([true, false, undefined, DEFAULT_ABR_DOWNSHIFT_FIT])('accepts abrDownshiftFit %j', abrDownshiftFit => {
    expect(() => validateConfig(config({ abrDownshiftFit }))).not.toThrow();
  });
  it.each([{ margin: 0 }, { margin: 1.1 }, { margin: NaN }, { windowMs: 0 }, { windowMs: 2_001 }, { windowMs: undefined },
    { excessMs: -1 }, { excessMs: Infinity }, { reprobeMs: -1 }, { reprobeMs: NaN }])('refuses abrDownshiftFit with %j', extra => {
    expect(() => validateConfig(fit(extra))).toThrow(RangeError);
  });
  it.each([null, 'on', 1])('refuses abrDownshiftFit %j', abrDownshiftFit => {
    expect(() => validateConfig(config({ abrDownshiftFit }))).toThrow(TypeError);
  });
  it.each(['abrUpshiftProbe', 'switchHoleSeek'])('refuses a %s that is not a boolean', name => {
    expect(() => validateConfig(config({ [name]: 'false' }))).toThrow(TypeError);
  });
});
