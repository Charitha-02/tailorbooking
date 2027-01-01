/* ============================================================================
   TailorBooking — Shared Client Utilities & Navigation Logic
   ============================================================================ */

const TB = (() => {
  const ORDER_PIPELINE = [
    'Pending Approval',
    'Pickup Scheduled',
    'Measured & Cut',
    'Stitching',
    'Fitting / Alteration',
    'Quality Check',
    'Ready for Delivery',
    'Delivered',
  ];

  async function api(url, options = {}) {
    const config = {
      method: options.method || 'GET',
      headers: {
        'Accept': 'application/json',
        ...(options.body ? { 'Content-Type': 'application/json' } : {}),
        ...(options.headers || {}),
      },
      credentials: 'same-origin',
    };
    if (options.body !== undefined) {
      config.body = typeof options.body === 'string' ? options.body : JSON.stringify(options.body);
    }

    let response;
    try {
      response = await fetch(url, config);
    } catch (networkErr) {
      throw new Error('Network error. Ensure the TailorBooking server is running.');
    }

    let data = {};
    const contentType = response.headers.get('content-type') || '';
    if (contentType.includes('application/json')) {
      data = await response.json();
    } else {
      data = { message: await response.text() };
    }

    if (!response.ok) {
      const msg = data.error || data.message || `Request failed (${response.status})`;
      throw new Error(msg);
    }
    return data;
  }

  function toast(message, type = 'info') {
    const container = document.getElementById('toast-container');
    if (!container) return;
    const el = document.createElement('div');
    el.className = `toast ${type}`;
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => {
      el.style.opacity = '0';
      el.style.transform = 'translateY(8px)';
      el.style.transition = 'all 0.25s ease';
      setTimeout(() => el.remove(), 260);
    }, 3800);
  }

  function esc(str) {
    if (str === null || str === undefined) return '';
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#039;');
  }

  function money(value) {
    const num = Number(value || 0);
    return `$${num.toFixed(2)}`;
  }

  function formatDate(isoOrDate) {
    if (!isoOrDate) return '—';
    const d = new Date(isoOrDate.length === 10 ? `${isoOrDate}T00:00:00` : isoOrDate);
    if (Number.isNaN(d.getTime())) return isoOrDate;
    return d.toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric' });
  }

  function formatDateTime(iso) {
    if (!iso) return '—';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleString('en-US', {
      month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit',
    });
  }

  function initials(name) {
    if (!name) return 'TB';
    return name.trim().split(/\s+/).slice(0, 2).map((p) => p[0].toUpperCase()).join('');
  }

  function stars(rating) {
    const full = Math.round(Math.max(0, Math.min(5, Number(rating || 0))));
    return '★'.repeat(full) + '☆'.repeat(5 - full);
  }

  function statusBadge(status) {
    const s = String(status || '').toLowerCase();
    if (['delivered', 'approved', 'resolved', 'published', 'closed'].includes(s)) return 'badge-sage';
    if (['pending approval', 'pending', 'open', 'simulated'].includes(s)) return 'badge-amber';
    if (['cancelled', 'rejected', 'suspended', 'failed', 'urgent', 'high'].includes(s)) return 'badge-terracotta';
    if (['stitching', 'measured & cut', 'fitting / alteration', 'quality check', 'in_review'].includes(s)) return 'badge-slate';
    return 'badge-brass';
  }

  function renderProgressTrack(currentStatus) {
    if (currentStatus === 'Cancelled') {
      return `<div class="banner-alert banner-terracotta mt-1" style="margin-bottom:0">This order was cancelled.</div>`;
    }
    const idx = ORDER_PIPELINE.indexOf(currentStatus);
    return `
      <div class="progress-track">
        ${ORDER_PIPELINE.map((step, i) => {
          const cls = i < idx ? 'done' : i === idx ? 'current' : '';
          const shortLabel = step
            .replace('Pending Approval', 'Booked')
            .replace('Pickup Scheduled', 'Pickup')
            .replace('Measured & Cut', 'Cut')
            .replace('Fitting / Alteration', 'Fitting')
            .replace('Quality Check', 'QC')
            .replace('Ready for Delivery', 'Ready');
          return `
            <div class="progress-step ${cls}" title="${esc(step)}">
              <div class="progress-dot"></div>
              <span>${esc(shortLabel)}</span>
            </div>
          `;
        }).join('')}
      </div>
    `;
  }

  function openModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.add('open');
  }

  function closeModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.remove('open');
  }

  function initTabs(containerSelector = document) {
    const buttons = containerSelector.querySelectorAll('.tab-btn[data-tab]');
    buttons.forEach((btn) => {
      btn.addEventListener('click', () => {
        const target = btn.getAttribute('data-tab');
        buttons.forEach((b) => b.classList.remove('active'));
        btn.classList.add('active');
        containerSelector.querySelectorAll('.tab-panel').forEach((panel) => {
          panel.classList.toggle('active', panel.id === target);
        });
      });
    });
  }

  async function logout() {
    try {
      await api('/api/auth/logout', { method: 'POST' });
    } catch (_) {
      // ignore error, still redirect
    }
    window.location.href = '/';
  }

  return {
    ORDER_PIPELINE,
    api,
    toast,
    esc,
    money,
    formatDate,
    formatDateTime,
    initials,
    stars,
    statusBadge,
    renderProgressTrack,
    openModal,
    closeModal,
    initTabs,
    logout,
  };
})();

document.addEventListener('DOMContentLoaded', () => {
  // Mobile menu toggle
  const toggle = document.getElementById('mobile-menu-btn');
  const navLinks = document.getElementById('primary-nav');
  if (toggle && navLinks) {
    toggle.addEventListener('click', () => {
      navLinks.classList.toggle('open');
    });
  }

  // Logout button
  document.querySelectorAll('[data-logout]').forEach((btn) => {
    btn.addEventListener('click', (e) => {
      e.preventDefault();
      TB.logout();
    });
  });

  // Close modal when clicking backdrop or close button
  document.querySelectorAll('.modal-backdrop').forEach((backdrop) => {
    backdrop.addEventListener('click', (e) => {
      if (e.target === backdrop) backdrop.classList.remove('open');
    });
  });
  document.querySelectorAll('[data-close-modal]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const id = btn.getAttribute('data-close-modal');
      if (id) TB.closeModal(id);
    });
  });
});
