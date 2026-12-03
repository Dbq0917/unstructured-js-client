import { describe, it, expect, vi } from 'vitest';
import { PDFDocument } from 'pdf-lib';
import { HTTPClient } from '../../src/lib/http.js';
import { SplitPdfHook } from '../../src/hooks/custom/SplitPdfHook.js';
import { HTTPClientExtension } from '../../src/hooks/custom/common.js';
import { BeforeRequestContext } from '../../src/hooks/types.js';

describe('SplitPdfHook', () => {
  it('should use custom HTTPClient configuration in sdkInit', () => {
    // Create a custom HTTPClient with specific configuration
    const customClient = new HTTPClient();
    const mockRequest = vi.fn();
    customClient.request = mockRequest;

    // Create SplitPdfHook and initialize it with custom client
    const hook = new SplitPdfHook();
    const result = hook.sdkInit({
      baseURL: new URL('https://api.example.com'),
      client: customClient,
    });

    // Verify the hook returns a client
    expect(result.client).toBeDefined();
    expect(result.baseURL).toEqual(new URL('https://api.example.com'));

    // Verify the hook's internal client is an HTTPClientExtension (not the raw base client)
    expect(hook.client).toBeInstanceOf(HTTPClientExtension);
  });

  it('should preserve custom client configuration when making requests', async () => {
    // Create a custom HTTPClient that tracks if it was called
    const customClient = new HTTPClient();
    let customClientCalled = false;
    const originalRequest = customClient.request.bind(customClient);

    customClient.request = async (request: Request) => {
      customClientCalled = true;
      // For non-no-op requests, the custom client should be called
      if (request.url !== 'https://no-op/') {
        return new Response('custom client response');
      }
      return originalRequest(request);
    };

    // Create SplitPdfHook and initialize with custom client
    const hook = new SplitPdfHook();
    hook.sdkInit({
      baseURL: new URL('https://api.example.com'),
      client: customClient,
    });

    // Make a non-no-op request through the hook's client
    const testRequest = new Request('https://api.example.com/test');
    const response = await hook.client!.request(testRequest);

    // Verify custom client was used
    expect(customClientCalled).toBe(true);
    expect(await response.text()).toBe('custom client response');
  });

  it('should handle no-op URL even with custom client', async () => {
    // Create a custom HTTPClient
    const customClient = new HTTPClient();
    let customClientCalled = false;
    customClient.request = async () => {
      customClientCalled = true;
      return new Response('should not be called for no-op');
    };

    // Create SplitPdfHook and initialize with custom client
    const hook = new SplitPdfHook();
    hook.sdkInit({
      baseURL: new URL('https://api.example.com'),
      client: customClient,
    });

    // Make a no-op request
    const noOpRequest = new Request('https://no-op/');
    const response = await hook.client!.request(noOpRequest);

    // Verify custom client was NOT called for no-op URL
    expect(customClientCalled).toBe(false);
    expect(response.status).toBe(200);
    expect(response.statusText).toBe('OK_NO_OP');
  });

  it('should cap shard concurrency and reuse a fixed worker pool when splitting', async () => {
    // 45 pages with concurrency level 2 produce 3 shards (20 pages each at most),
    // so 3 shards must be served by a fixed pool of 2 workers.
    const pdf = await PDFDocument.create();
    for (let page = 0; page < 45; page++) {
      pdf.addPage();
    }
    const pdfBytes = await pdf.save();
    const file = new File([pdfBytes], 'policies.pdf', { type: 'application/pdf' });

    const customClient = new HTTPClient();
    let inFlight = 0;
    let maxInFlight = 0;
    const sentStartPages: string[] = [];
    customClient.request = async (request: Request) => {
      inFlight += 1;
      maxInFlight = Math.max(maxInFlight, inFlight);
      const form = await request.clone().formData();
      sentStartPages.push(String(form.get('starting_page_number')));
      await new Promise((resolve) => setTimeout(resolve, 15));
      inFlight -= 1;
      return new Response('[]', {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    };

    const hook = new SplitPdfHook();
    hook.sdkInit({
      baseURL: new URL('https://api.example.com'),
      client: customClient,
    });

    const formData = new FormData();
    formData.set('files', file);
    formData.set('split_pdf_page', 'true');
    formData.set('split_pdf_concurrency_level', '2');
    const request = new Request('https://api.example.com/general/v0/general', {
      method: 'POST',
      body: formData,
    });

    const hookCtx = { operationID: 'partition-test' } as BeforeRequestContext;
    await hook.beforeRequest(hookCtx, request);
    const responses = await hook.awaitAllRequests(hookCtx.operationID);

    // Shard concurrency never exceeds the fixed pool size of 2 workers.
    expect(maxInFlight).toBe(2);
    // All 3 shards were sent exactly once, so at least one pooled worker
    // was reused for a second shard.
    expect(sentStartPages.sort()).toEqual(['1', '21', '41']);
    expect(responses.get('success')).toHaveLength(3);
    expect(responses.get('failed')).toHaveLength(0);
    expect(hook.partitionLedgers[hookCtx.operationID]?.doneCount()).toBe(3);
  });
});
