import { useCallback, useEffect, useState } from 'react';
import { Loader2 } from 'lucide-react';
import { toast } from 'sonner';

import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Button } from '@/components/ui/button';
import { Switch } from '@/components/ui/switch';
import { api } from '../../api/client';
import { getErrorMessage } from './types';
import { usePairingCode } from './hooks/usePairingCode';
import { usePairedChats } from './hooks/usePairedChats';
import { PairingSection } from './PairingSection';

interface UserQQOneBotConfig {
  wsUrl: string;
  hasAccessToken: boolean;
  accessTokenMasked: string | null;
  enabled: boolean;
  connected: boolean;
  updatedAt: string | null;
}

export function QQOneBotChannelCard() {
  const [config, setConfig] = useState<UserQQOneBotConfig | null>(null);
  const [wsUrl, setWsUrl] = useState('');
  const [accessToken, setAccessToken] = useState('');
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [testing, setTesting] = useState(false);
  const [toggling, setToggling] = useState(false);

  const enabled = config?.enabled ?? false;

  const pairing = usePairingCode({
    endpoint: '/api/config/user-im/qqob/pairing-code',
  });
  const paired = usePairedChats({
    endpoint: '/api/config/user-im/qqob/paired-chats',
  });

  const loadConfig = useCallback(async () => {
    setLoading(true);
    try {
      const data = await api.get<UserQQOneBotConfig>('/api/config/user-im/qqob');
      setConfig(data);
      setWsUrl(data.wsUrl || '');
      setAccessToken('');
    } catch {
      setConfig(null);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    loadConfig();
    paired.load();
  }, [loadConfig, paired.load]);

  const handleToggle = async (newEnabled: boolean) => {
    setToggling(true);
    try {
      const data = await api.put<UserQQOneBotConfig>('/api/config/user-im/qqob', {
        enabled: newEnabled,
      });
      setConfig(data);
      toast.success(`QQ OneBot 渠道已${newEnabled ? '启用' : '停用'}`);
    } catch (err) {
      toast.error(getErrorMessage(err, '切换 QQ OneBot 渠道状态失败'));
    } finally {
      setToggling(false);
    }
  };

  const handleSave = async () => {
    setSaving(true);
    try {
      const url = wsUrl.trim();

      if (!url) {
        toast.error('请填写 OneBot WebSocket 地址');
        setSaving(false);
        return;
      }

      const payload: Record<string, string | boolean> = {
        wsUrl: url,
        enabled: true,
      };
      if (accessToken.trim()) payload.accessToken = accessToken.trim();
      const data = await api.put<UserQQOneBotConfig>(
        '/api/config/user-im/qqob',
        payload,
      );
      setConfig(data);
      setAccessToken('');
      toast.success('QQ OneBot 配置已保存');
    } catch (err) {
      toast.error(getErrorMessage(err, '保存 QQ OneBot 配置失败'));
    } finally {
      setSaving(false);
    }
  };

  const handleTest = async () => {
    setTesting(true);
    try {
      await api.post('/api/config/user-im/qqob/test');
      toast.success('QQ OneBot 连接测试成功');
    } catch (err) {
      toast.error(getErrorMessage(err, 'QQ OneBot 连接测试失败'));
    } finally {
      setTesting(false);
    }
  };

  return (
    <div className="rounded-xl border border-border bg-card overflow-hidden">
      <div className="flex items-center justify-between px-5 py-4 border-b border-border bg-muted/50">
        <div className="flex items-center gap-2">
          <span
            className={`inline-block w-2 h-2 rounded-full ${config?.connected ? 'bg-success' : 'bg-muted-foreground/40'}`}
          />
          <div>
            <h3 className="text-sm font-semibold text-foreground">
              QQ (OneBot)
            </h3>
            <p className="text-xs text-muted-foreground mt-0.5">
              通过 OneBot v11 协议连接 NapCat / go-cqhttp
            </p>
          </div>
        </div>
        <Switch
          checked={enabled}
          disabled={loading || toggling}
          onCheckedChange={handleToggle}
        />
      </div>

      <div
        className={`px-5 py-4 space-y-4 transition-opacity ${!enabled ? 'opacity-50 pointer-events-none' : ''}`}
      >
        {loading ? (
          <div className="text-sm text-muted-foreground">加载中...</div>
        ) : (
          <>
            {config?.hasAccessToken && (
              <div className="text-xs text-muted-foreground">
                当前 Token: {config.accessTokenMasked || '已配置'}
              </div>
            )}
            <div className="grid md:grid-cols-2 gap-3">
              <div>
                <Label className="text-xs text-muted-foreground mb-1">
                  WebSocket 地址
                </Label>
                <Input
                  type="text"
                  value={wsUrl}
                  onChange={(e) => setWsUrl(e.target.value)}
                  placeholder="ws://127.0.0.1:3001"
                />
              </div>
              <div>
                <Label className="text-xs text-muted-foreground mb-1">
                  Access Token（可选）
                </Label>
                <Input
                  type="password"
                  value={accessToken}
                  onChange={(e) => setAccessToken(e.target.value)}
                  placeholder={
                    config?.hasAccessToken ? '留空不修改' : 'OneBot 访问令牌'
                  }
                />
              </div>
            </div>
            <div className="flex flex-wrap items-center gap-3">
              <Button onClick={handleSave} disabled={saving}>
                {saving && <Loader2 className="size-4 animate-spin" />}
                保存 QQ OneBot 配置
              </Button>
              {config?.wsUrl && (
                <Button
                  variant="outline"
                  onClick={handleTest}
                  disabled={testing}
                >
                  {testing && <Loader2 className="size-4 animate-spin" />}
                  测试连接
                </Button>
              )}
            </div>

            {config?.wsUrl && (
              <PairingSection
                channelName="QQ OneBot"
                pairing={pairing}
                paired={paired}
              />
            )}
          </>
        )}
      </div>
    </div>
  );
}
