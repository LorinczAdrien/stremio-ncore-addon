import type { Context } from 'hono';
import { HTTPException } from 'hono/http-exception';
import { streamQuerySchema } from '@/schemas/stream.schema';
import type { TorrentService } from '@/services/torrent';
import type { StreamService } from '@/services/stream';
import type { UserService } from '@/services/user';
import type { TorrentStoreService } from '@/services/torrent-store';
import { playSchema } from '@/schemas/play.schema';
import { request as httpRequest } from 'node:http';
import type { HttpBindings } from '@hono/node-server';
import { RESPONSE_ALREADY_SENT } from '@hono/node-server/utils/response';
import { HttpStatusCode } from '@/types/http';
import type { TorrentSourceManager } from '@/services/torrent-source';

export class StreamController {
  constructor(
    private torrentSource: TorrentSourceManager,
    private torrentService: TorrentService,
    private streamService: StreamService,
    private userService: UserService,
    private torrentStoreService: TorrentStoreService,
  ) {}

  public async getStreamsForMedia(c: Context) {
    const params = c.req.param();
    const result = streamQuerySchema.safeParse(params);
    if (!result.success) {
      throw new HTTPException(HttpStatusCode.BAD_REQUEST, {
        message: result.error.message,
      });
    }
    const { imdbId, type, episode, season, deviceToken } = result.data;

    const user = await this.userService.getUserByDeviceTokenOrThrow(deviceToken);

    const torrents = await this.torrentSource.getTorrentsForImdbId({
      imdbId,
      type,
      season,
      episode,
    });

    const orderedTorrents = await this.streamService.orderTorrents({
      torrents,
      season,
      episode,
      user,
    });

    const { preferredLanguage } = user;

    const streams = orderedTorrents.map((torrent, i) =>
      this.streamService.convertTorrentToStream({
        torrent,
        isRecommended: i === 0,
        deviceToken,
        season,
        episode,
        preferredLanguage,
      }),
    );

    return c.json({ streams });
  }

  public async play(c: Context) {
    const params = c.req.param();
    const result = playSchema.safeParse(params);
    if (!result.success) {
      throw new HTTPException(HttpStatusCode.BAD_REQUEST, {
        message: result.error.message,
      });
    }
    const { sourceName, sourceId, infoHash, fileIdx } = result.data;

    let torrent = await this.torrentStoreService.getTorrent(infoHash);

    if (!torrent) {
      const torrentUrl = await this.torrentSource.getTorrentUrlBySourceId({
        sourceId,
        sourceName,
      });
      if (!torrentUrl) {
        throw new HTTPException(HttpStatusCode.NOT_FOUND, {
          message: 'Torrent not found',
        });
      }
      const torrentFilePath = await this.torrentService.downloadTorrentFile(torrentUrl);
      torrent = await this.torrentStoreService.addTorrent(torrentFilePath);
    }
    const file = torrent.files[Number(fileIdx)]!;

    const streamingUrl = this.torrentStoreService.getFileStreamingUrl({
      infoHash: torrent.infoHash,
      filePath: file.path,
    });
    // Write the torrent server's response straight to the client instead of going through fetch():
    // fetch() lowercases header names, and Samsung TVs only treat a stream as seekable when they
    // see the canonical "Accept-Ranges" / "Content-Range" spelling.
    const { incoming, outgoing } = c.env as HttpBindings;
    const range = c.req.header('range');
    const upstream = httpRequest(
      streamingUrl,
      { method: c.req.method, headers: range ? { range } : {} },
      (response) => {
        const headers: Record<string, string> = { 'Access-Control-Allow-Origin': '*' };
        for (const name of FORWARDED_STREAM_HEADERS) {
          const value = response.headers[name];
          if (typeof value === 'string') {
            headers[canonicalHeaderName(name)] = value;
          }
        }
        outgoing.writeHead(response.statusCode ?? HttpStatusCode.INTERNAL_SERVER_ERROR, headers);
        response.pipe(outgoing);
      },
    );
    upstream.on('error', () => {
      if (!outgoing.headersSent) {
        outgoing.writeHead(HttpStatusCode.INTERNAL_SERVER_ERROR).end();
      } else {
        outgoing.destroy();
      }
    });
    // Stop reading from the torrent server as soon as the client goes away
    incoming.on('close', () => upstream.destroy());
    outgoing.on('close', () => upstream.destroy());
    upstream.end();
    return RESPONSE_ALREADY_SENT;
  }
}

const FORWARDED_STREAM_HEADERS = ['content-type', 'content-length', 'content-range', 'accept-ranges'];

const canonicalHeaderName = (name: string) =>
  name
    .split('-')
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join('-');
